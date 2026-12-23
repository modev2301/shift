//! Transfers of many files over one connection setup.
//!
//! Large files go one after the other, since each already uses parallel streams. Small files cost
//! mostly round trips, so several sessions work through them at once, in batches.

use crate::base::TransferReport;
use crate::client::{Client, PullOptions};
use crate::error::TransferError;
use crate::transfer::inline::{Small, MAX_INLINE};
use crate::transfer::push::PushOptions;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Files up to this size are sent in a single range, so parallel streams do not help them.
const SMALL_FILE: u64 = crate::base::MIN_RANGE_SIZE;
/// Sessions used for small files. Below the server's default limit per address.
const SMALL_FILE_SESSIONS: usize = 8;
/// Limits of one batch of inline files. All its requests are sent before any answer is read, so
/// both the requests of a download and the answers to an upload have to fit in socket buffers.
const BATCH_FILES: usize = 64;
const BATCH_BYTES: u64 = 1024 * 1024;
const BATCH_PATH_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone)]
pub enum Item {
    Push {
        local: PathBuf,
        remote: String,
        size: u64,
        opts: PushOptions,
    },
    /// The size may be `u64::MAX` if unknown.
    Pull {
        remote: String,
        local: PathBuf,
        size: u64,
        opts: PullOptions,
    },
}

impl Item {
    fn size(&self) -> u64 {
        match self {
            Item::Push { size, .. } | Item::Pull { size, .. } => *size,
        }
    }

    fn remote(&self) -> &str {
        match self {
            Item::Push { remote, .. } | Item::Pull { remote, .. } => remote,
        }
    }

    /// What reports call this file: the source.
    pub fn name(&self) -> String {
        match self {
            Item::Push { local, .. } => local.display().to_string(),
            Item::Pull { remote, .. } => remote.clone(),
        }
    }

    /// The form in which it can be part of a batch.
    fn inline(&self) -> Option<Small> {
        let (local, remote, push) = match self {
            Item::Push { opts, .. } if opts.skip_unchanged => return None,
            Item::Pull { opts, .. } if opts.skip_unchanged => return None,
            Item::Push { local, remote, .. } => (local, remote, true),
            Item::Pull { local, remote, .. } => (local, remote, false),
        };
        (self.size() <= MAX_INLINE).then(|| Small { local: local.clone(), remote: remote.clone(), push })
    }

    async fn run(&self, client: &mut Client) -> Result<TransferReport, TransferError> {
        match self {
            Item::Push { local, remote, opts, .. } => client.push(local, remote, *opts).await,
            Item::Pull { remote, local, opts, .. } => client.pull_with(remote, local, *opts).await,
        }
    }
}

type Outcome = (Item, Result<TransferReport, TransferError>);
type Queue = Arc<Mutex<VecDeque<Item>>>;

/// Transfer all items. One failing does not stop the others; every outcome goes to `on_done`.
pub async fn run(
    client: &mut Client,
    items: Vec<Item>,
    mut on_done: impl FnMut(Item, Result<TransferReport, TransferError>),
) {
    let (small, large): (VecDeque<_>, Vec<_>) = {
        let (s, l): (Vec<_>, Vec<_>) = items.into_iter().partition(|i| i.size() <= SMALL_FILE);
        (s.into(), l)
    };
    for item in large {
        let result = item.run(client).await;
        on_done(item, result);
    }

    let sessions = SMALL_FILE_SESSIONS.min(small.len());
    if sessions < 2 {
        for item in small {
            let result = item.run(client).await;
            on_done(item, result);
        }
        return;
    }
    let queue: Queue = Arc::new(Mutex::new(small));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut helpers = JoinSet::new();
    for _ in 1..sessions {
        helpers.spawn(help(client.sibling(), queue.clone(), tx.clone()));
    }
    drop(tx);
    // Bars of concurrent files would overwrite each other.
    let show_progress = std::mem::replace(&mut client.opts.show_progress, false);
    // The established session is enough by itself, should the server refuse the others.
    loop {
        let batch = next_batch(&queue, client);
        if !batch.is_empty() {
            for (item, result) in run_batch(client, batch).await {
                let result = match result {
                    Some(r) => r,
                    None => item.run(client).await,
                };
                on_done(item, result);
            }
            while let Ok((item, result)) = rx.try_recv() {
                on_done(item, result);
            }
        } else if let Some((item, result)) = rx.recv().await {
            on_done(item, result);
        } else if queue.lock().unwrap().is_empty() {
            // All helpers are gone and none of them put anything back.
            break;
        }
    }
    client.opts.show_progress = show_progress;
}

/// Take the next files that can share a round trip, or a single one that cannot.
fn next_batch(queue: &Queue, client: &Client) -> Vec<Item> {
    let mut queue = queue.lock().unwrap();
    let mut batch: Vec<Item> = queue.pop_front().into_iter().collect();
    // Inline files are never compressed.
    let can_batch = |i: &Item| !client.opts.compress && i.inline().is_some();
    if !batch.first().is_some_and(can_batch) {
        return batch;
    }
    let (mut bytes, mut path_bytes) = (batch[0].size(), 0);
    while let Some(next) = queue.front().filter(|i| batch.len() < BATCH_FILES && can_batch(i)) {
        bytes += next.size();
        path_bytes += next.remote().len();
        if bytes > BATCH_BYTES || path_bytes > BATCH_PATH_BYTES {
            break;
        }
        batch.extend(queue.pop_front());
    }
    batch
}

async fn run_batch(
    client: &mut Client,
    batch: Vec<Item>,
) -> Vec<(Item, Option<Result<TransferReport, TransferError>>)> {
    let small: Option<Vec<Small>> = batch.iter().map(Item::inline).collect();
    match small {
        Some(small) if !client.opts.compress => {
            let results = client.inline_batch(small).await;
            batch.into_iter().zip(results).collect()
        }
        _ => {
            let mut out = Vec::new();
            for item in batch {
                let result = item.run(client).await;
                out.push((item, Some(result)));
            }
            out
        }
    }
}

/// Work through the queue on an additional session. Files it cannot decide go back for another
/// session, and so does everything if its very first file fails: the reason may then be the
/// session itself (a server limit, say).
async fn help(mut client: Client, queue: Queue, done: mpsc::UnboundedSender<Outcome>) {
    let mut proven = false;
    loop {
        let batch = next_batch(&queue, &client);
        if batch.is_empty() {
            return;
        }
        let results = run_batch(&mut client, batch).await;
        if !proven && !matches!(results[0].1, Some(Ok(_))) {
            queue.lock().unwrap().extend(results.into_iter().map(|(item, _)| item));
            return;
        }
        proven = true;
        let mut undecided = false;
        for (item, result) in results {
            match result {
                Some(result) => {
                    if done.send((item, result)).is_err() {
                        return;
                    }
                }
                None => {
                    undecided = true;
                    queue.lock().unwrap().push_back(item);
                }
            }
        }
        if undecided {
            return;
        }
    }
}
