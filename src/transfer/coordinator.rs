//! Client-side scheduling of ranges over parallel data streams.
//!
//! Workers each own one stream and pull ranges from a shared queue. A worker that fails or stalls
//! returns its unconfirmed ranges to the queue and is replaced. In automatic mode, streams are
//! added while doing so measurably increases throughput.

use super::framing::{frame, proto, read_error, read_header, read_reply, timed, write_frame, Encoder, Role, Stream};
use super::receiver::{receive_chunk, Buffers};
use super::sender::{send_range, SendOptions};
use crate::base::{FileRange, RangeQueue};
use crate::error::TransferError;
use crate::file_io::{blocking, start_writeback, write_all_at};
use crate::integrity::{hash_part, Hash, PartHasher};
use crate::progress::Progress;
use crate::transport::Connector;
use std::fs::File;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Worker failures tolerated without a single range completing in between.
const MAX_CONSECUTIVE_FAILURES: u32 = 6;
/// Few enough that the requests always fit in socket buffers while the server is sending.
const REQUESTS_AHEAD: usize = 1024;
const SCALE_INTERVAL: Duration = Duration::from_secs(2);
/// Extra streams must raise throughput by this factor to justify adding more.
const SCALE_GAIN: f64 = 1.05;

#[derive(Clone, Copy)]
pub enum Direction {
    Push(SendOptions),
    Pull,
}

/// One file being transferred.
pub struct Job {
    pub file: Arc<File>,
    pub size: u64,
    /// Hash the ranges, which then have to be those of [`crate::base::plan_ranges`]. Received
    /// ranges are read back for it. Otherwise their hashes are reported as zeroes.
    pub hash: bool,
    pub direction: Direction,
    pub progress: Progress,
}

impl Job {
    /// Transfer one range over `s`, returning its hash. Progress is also added to `moved`.
    pub async fn run<S: Stream + ?Sized>(
        &self,
        s: &mut S,
        range: FileRange,
        moved: &mut u64,
    ) -> Result<Hash, TransferError> {
        let on_progress = |n| {
            *moved += n;
            self.progress.add(n);
        };
        match self.direction {
            Direction::Push(opts) => {
                let hasher = self.hash.then(|| PartHasher::new(range, self.size));
                match send_range(&mut &mut *s, &self.file, range, opts, hasher, on_progress).await {
                    Err(e) if e.is_transient() => Err(reported_error(s).await.unwrap_or(e)),
                    r => Ok(r?.unwrap_or_default()),
                }
            }
            Direction::Pull => self.fetch(s, range, on_progress).await,
        }
    }

    async fn fetch<S: Stream + ?Sized>(
        &self,
        mut s: &mut S,
        range: FileRange,
        on_progress: impl FnMut(u64),
    ) -> Result<Hash, TransferError> {
        request(&mut s, range).await?;
        self.receive(s, range, on_progress).await
    }

    /// Download ranges one after the other on one stream, requesting ahead to avoid a round trip
    /// for each.
    pub async fn fetch_all<S: Stream + ?Sized>(
        &self,
        mut s: &mut S,
        ranges: Vec<FileRange>,
        mut on_done: impl FnMut(FileRange, Hash),
    ) -> Result<(), TransferError> {
        let mut requested = 0;
        for (i, &range) in ranges.iter().enumerate() {
            while requested < ranges.len().min(i + REQUESTS_AHEAD) {
                request(&mut s, ranges[requested]).await?;
                requested += 1;
            }
            on_done(range, self.receive(s, range, |n| self.progress.add(n)).await?);
        }
        Ok(())
    }

    async fn receive<S: Stream + ?Sized>(
        &self,
        mut s: &mut S,
        range: FileRange,
        mut on_progress: impl FnMut(u64),
    ) -> Result<Hash, TransferError> {
        let mut bufs = Buffers::default();
        let mut pos = range.start;
        while pos < range.end {
            let (ty, len) =
                timed(read_header(&mut s)).await?.ok_or_else(|| TransferError::NetworkError("stream closed".into()))?;
            match ty {
                frame::DATA => {}
                frame::ERROR => return Err(read_error(&mut s, len).await),
                _ => return Err(proto("expected data")),
            }
            let file = self.file.clone();
            let expected = pos;
            let (h, ()) = receive_chunk(&mut s, len, FileRange::new(pos, range.end), &mut bufs, move |data, offset| {
                if offset != expected {
                    return Err(proto("data out of order"));
                }
                Ok(write_all_at(&file, data, offset)?)
            })
            .await?;
            pos += h.raw_len as u64;
            on_progress(h.raw_len as u64);
        }
        if !self.hash {
            return Ok(Hash::default());
        }
        let (file, size) = (self.file.clone(), self.size);
        blocking(move || {
            start_writeback(&file, range.start, range.size());
            hash_part(&file, range, size)
        })
        .await
    }
}

async fn request<S: Stream + ?Sized>(mut s: &mut S, r: FileRange) -> Result<(), TransferError> {
    write_frame(&mut s, frame::REQUEST, &Encoder::default().u64(r.start).u64(r.end).0).await
}

/// After a failed write: the reason the server gave before it hung up, if it gave one.
async fn reported_error<S: Stream + ?Sized>(mut s: &mut S) -> Option<TransferError> {
    let read = async {
        while read_reply(&mut s).await?.0 != frame::ERROR {}
        Ok::<_, TransferError>(())
    };
    match tokio::time::timeout(Duration::from_millis(500), read).await {
        Ok(Err(e @ TransferError::RemoteError(_))) => Some(e),
        _ => None,
    }
}

pub struct Plan {
    pub connector: Arc<Connector>,
    pub transfer_id: [u8; 16],
    pub initial_streams: usize,
    /// Equal to `initial_streams` when the user fixed the stream count.
    pub max_streams: usize,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct StreamStats {
    pub peak: usize,
    pub failures: usize,
}

struct Shared {
    job: Job,
    plan: Plan,
    queue: RangeQueue,
}

type Done = mpsc::UnboundedSender<(FileRange, Hash)>;

/// Work a stream has taken on that would be lost if it failed now.
#[derive(Default)]
struct Unconfirmed {
    ranges: Vec<FileRange>,
    bytes: u64,
}

async fn worker(shared: Arc<Shared>, done: Done, delay: Duration) -> Result<(), TransferError> {
    tokio::time::sleep(delay).await;
    let mut unconfirmed = Unconfirmed::default();
    let result = drive_stream(&shared, &done, &mut unconfirmed).await;
    if let Err(e) = &result {
        tracing::debug!(error = %e, ranges = unconfirmed.ranges.len(), "data stream failed");
        shared.job.progress.sub(unconfirmed.bytes);
        shared.queue.requeue(unconfirmed.ranges);
    }
    result
}

async fn drive_stream(shared: &Shared, done: &Done, unconfirmed: &mut Unconfirmed) -> Result<(), TransferError> {
    let push = matches!(shared.job.direction, Direction::Push(_));
    if shared.queue.is_empty() {
        return Ok(());
    }
    let (mut stream, _) = shared.plan.connector.open(Role::Data(shared.plan.transfer_id)).await?;
    while let Some(range) = shared.queue.pop() {
        unconfirmed.ranges.push(range);
        let hash = shared.job.run(&mut *stream, range, &mut unconfirmed.bytes).await?;
        let _ = done.send((range, hash));
        if !push {
            // Written locally. When pushing, data may still be in flight until END is echoed.
            *unconfirmed = Unconfirmed::default();
        }
    }
    write_frame(&mut stream, frame::END, &[]).await?;
    if push {
        match read_reply(&mut stream).await? {
            (frame::END, _) => {}
            _ => return Err(proto("expected END")),
        }
    }
    Ok(())
}

/// Transfer `ranges`, calling `on_done` for each as it completes.
pub async fn run(
    job: Job,
    plan: Plan,
    ranges: Vec<FileRange>,
    mut on_done: impl FnMut(FileRange, Hash) + Send,
) -> Result<StreamStats, TransferError> {
    let max = plan.max_streams.min(ranges.len());
    let mut target = plan.initial_streams.clamp(1, max.max(1));
    let shared = Arc::new(Shared { job, plan, queue: RangeQueue::new(ranges) });
    let (done_tx, mut done_rx) = mpsc::unbounded_channel();
    let mut workers = JoinSet::new();
    let mut stats = StreamStats { peak: target, failures: 0 };
    let mut consecutive_failures = 0;
    for _ in 0..target {
        workers.spawn(worker(shared.clone(), done_tx.clone(), Duration::ZERO));
    }

    let mut tick = tokio::time::interval(SCALE_INTERVAL);
    tick.tick().await;
    let mut last = (Instant::now(), shared.job.progress.done());
    let mut best_rate = 0.0;
    let mut scaling = target < max;

    // Dropping `workers` on early return aborts the remaining tasks.
    loop {
        tokio::select! {
            Some((range, hash)) = done_rx.recv() => {
                consecutive_failures = 0;
                on_done(range, hash);
            }
            joined = workers.join_next() => match joined {
                None => break,
                Some(Ok(Ok(()))) => {}
                Some(Ok(Err(e))) => {
                    stats.failures += 1;
                    consecutive_failures += 1;
                    if !e.is_transient() || consecutive_failures > MAX_CONSECUTIVE_FAILURES {
                        return Err(e);
                    }
                    let delay = Duration::from_millis(100 << consecutive_failures);
                    workers.spawn(worker(shared.clone(), done_tx.clone(), delay));
                }
                Some(Err(e)) => return Err(TransferError::Io(std::io::Error::other(e))),
            },
            _ = tick.tick(), if scaling => {
                let now = (Instant::now(), shared.job.progress.done());
                let rate = now.1.saturating_sub(last.1) as f64 / (now.0 - last.0).as_secs_f64();
                last = now;
                if rate < best_rate * SCALE_GAIN || shared.queue.len() <= target {
                    scaling = false;
                    continue;
                }
                best_rate = rate;
                let add = target.div_ceil(2).min(max - target);
                for _ in 0..add {
                    workers.spawn(worker(shared.clone(), done_tx.clone(), Duration::ZERO));
                }
                target += add;
                stats.peak = target;
                scaling = target < max;
            }
        }
    }
    while let Ok((range, hash)) = done_rx.try_recv() {
        on_done(range, hash);
    }
    Ok(stats)
}
