//! Client side of an upload.

use super::coordinator::{self, Direction, Job, Plan, StreamStats};
use super::delta::{self, NewIs};
use super::framing::{encode_ranges, frame, proto, read_reply, write_frame, Decoder, Encoder};
use super::sender::SendOptions;
use crate::base::{plan_ranges, FileRange, TransferReport, TransferStatus, MIN_RANGE_SIZE};
use crate::client::Client;
use crate::config::MAX_STREAMS;
use crate::error::TransferError;
use crate::file_io::{blocking, mode_of};
use crate::integrity::{hash_range, Hash};
use crate::paths::MAX_PATH_LEN;
use crate::progress::Progress;
use crate::resume::{Checkpoint, SourceId};
use crate::utils::{initial_streams, is_file_compressible};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

/// Set in `PUSH` when the hash is included and the server may answer "already have it".
pub(crate) const PUSH_CHECK: u8 = 1;

#[derive(Debug, Clone, Copy, Default)]
pub struct PushOptions {
    /// Skip the transfer if the server already has identical content.
    pub skip_unchanged: bool,
    /// The file's hash, if already computed.
    pub known_hash: Option<Hash>,
}

impl Client {
    /// Upload `local` to `remote`, a `/`-separated path relative to the server's directory.
    pub async fn push(
        &mut self,
        local: &Path,
        remote: &str,
        opts: PushOptions,
    ) -> Result<TransferReport, TransferError> {
        if remote.len() > MAX_PATH_LEN {
            return Err(TransferError::PathDenied("path too long".into()));
        }
        let start = Instant::now();
        let file = Arc::new(std::fs::File::open(local)?);
        let meta = file.metadata()?;
        let source = SourceId::of(&meta);
        let size = source.size;

        let hash_all = || {
            let f = file.clone();
            blocking(move || hash_range(&f, 0, size))
        };
        let mut known = opts.known_hash;
        if opts.skip_unchanged && known.is_none() {
            known = Some(hash_all().await?);
        }

        let mut control = self.acquire().await?;
        let flags = if opts.skip_unchanged { PUSH_CHECK } else { 0 };
        let msg = Encoder::default()
            .str(remote)
            .u64(size)
            .u8(flags)
            .raw(&known.unwrap_or_default())
            .u64(source.mtime_ns as u64)
            .u16(mode_of(&meta));
        write_frame(&mut control, frame::PUSH, &msg.0).await?;

        let mut report = TransferReport {
            file: local.display().to_string(),
            file_size: size,
            rtt_ms: self.rtt.as_secs_f64() * 1000.0,
            transport: self.transport_name(),
            ..Default::default()
        };
        let (transfer_id, has_partial, old_size) = match read_reply(&mut control).await {
            Ok((frame::PUSH_SKIP, _)) => {
                self.release(control);
                // The checkpoint of an earlier attempt is of no more use.
                let _ = crate::resume::delete_checkpoint(local);
                report.status = TransferStatus::Skipped;
                report.duration_ms = start.elapsed().as_millis() as u64;
                return Ok(report);
            }
            Ok((frame::PUSH_READY, p)) => {
                let mut d = Decoder(&p);
                (d.array::<16>()?, d.u8()? == 1, d.u64()?)
            }
            Ok(_) => return Err(proto("unexpected reply to PUSH")),
            Err(e @ TransferError::RemoteError(_)) => {
                // The server refused this file but remains in sync.
                self.release(control);
                return Err(e);
            }
            Err(e) => return Err(e),
        };

        let plan = plan_ranges(size);
        let mut checkpoint = open_checkpoint(local, source, &plan);
        let mut todo = plan.clone();
        if let Some(cp) = &mut checkpoint {
            let done = cp.completed(&plan);
            if !done.is_empty() {
                // Trust nothing: the server re-hashes what it has on disk.
                let ok = if has_partial {
                    write_frame(&mut control, frame::VERIFY, &encode_ranges(&done)).await?;
                    match read_reply(&mut control).await? {
                        (frame::VERIFY_RESULT, r) if r.len() == done.len() => r,
                        _ => return Err(proto("bad VERIFY reply")),
                    }
                } else {
                    vec![0; done.len()]
                };
                let (good, bad): (Vec<_>, Vec<_>) = done.iter().zip(&ok).partition(|(_, &ok)| ok == 1);
                cp.forget(&bad.iter().map(|((r, _), _)| *r).collect::<Vec<_>>())?;
                let good: std::collections::HashSet<u64> = good.iter().map(|((r, _), _)| r.start).collect();
                todo.retain(|r| !good.contains(&r.start));
            }
        }
        report.ranges_total = plan.len();
        report.ranges_resumed = plan.len() - todo.len();
        // Continuing an interrupted transfer takes precedence.
        if report.ranges_resumed == 0 && delta::is_worth_trying(self.opts.delta, self.rtt, size, old_size) {
            if let Some(d) = delta::compare(&mut control, file.clone(), size, old_size, NewIs::Local).await? {
                delta::request_copies(&mut control, &d.copies).await?;
                todo = d.gaps;
                report.ranges_total = todo.len();
                report.bytes_reused = size - todo.iter().map(FileRange::size).sum::<u64>();
                // The old version stays in place, so another attempt can start with it again.
                checkpoint.take().map(Checkpoint::delete).transpose()?;
            }
        }

        // Without --update the hash is computed while the data is being sent.
        let hash_task = known.is_none().then(|| tokio::spawn(hash_all()));

        let name = local.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let progress = Progress::new(size, &name, self.opts.show_progress);
        let resumed = size - todo.iter().map(FileRange::size).sum::<u64>();
        progress.add(resumed);
        let send = SendOptions::new(self.opts.chunk_size, self.opts.compress && is_file_compressible(local));
        let job = Job { file: file.clone(), direction: Direction::Push(send), progress: progress.clone() };
        let stats = self
            .move_ranges(&mut control, job, transfer_id, todo, &mut report, |r, h| {
                if let Some(cp) = &mut checkpoint {
                    if let Err(e) = cp.record(r, h) {
                        tracing::warn!("cannot update checkpoint, resume may be incomplete: {e}");
                    }
                }
            })
            .await;
        progress.finish();
        report.stream_failures = stats?.failures;

        let hash = match (known, hash_task) {
            (Some(h), _) => h,
            (None, Some(t)) => t.await.map_err(|e| TransferError::Io(std::io::Error::other(e)))??,
            (None, None) => unreachable!("hashed in either case"),
        };
        write_frame(&mut control, frame::FINISH, &hash).await?;
        match read_reply(&mut control).await? {
            (frame::FINISH_OK, _) => {}
            (frame::HASH_MISMATCH, _) => {
                if let Some(cp) = checkpoint {
                    cp.delete()?;
                }
                return Err(TransferError::IntegrityCheckFailed(format!(
                    "{}: content changed during transfer; run again",
                    local.display()
                )));
            }
            _ => return Err(proto("unexpected reply to FINISH")),
        }
        self.release(control);
        if let Some(cp) = checkpoint {
            cp.delete()?;
        }
        finish_report(&mut report, progress.done() - resumed, start);
        Ok(report)
    }

    /// Move `todo` over the control stream if it is small or one stream was requested, else over
    /// parallel data streams.
    pub(super) async fn move_ranges(
        &self,
        control: &mut super::framing::BoxStream,
        job: Job,
        transfer_id: [u8; 16],
        todo: Vec<FileRange>,
        report: &mut TransferReport,
        mut on_done: impl FnMut(FileRange, Hash) + Send,
    ) -> Result<StreamStats, TransferError> {
        let initial = match self.opts.streams {
            Some(n) => n.clamp(1, MAX_STREAMS),
            // One stream is enough for a few scattered changes.
            None if todo.iter().map(FileRange::size).sum::<u64>() <= MIN_RANGE_SIZE => 1,
            None => initial_streams(report.file_size, report.rtt_ms),
        }
        .min(todo.len());
        report.streams_initial = initial.max(1);
        report.streams_peak = report.streams_initial;
        if initial <= 1 {
            if let Direction::Pull = job.direction {
                job.fetch_all(&mut **control, todo, on_done).await?;
                return Ok(StreamStats { peak: 1, failures: 0 });
            }
            for range in todo {
                let hash = job.run(&mut **control, range, &mut 0).await?;
                on_done(range, hash);
            }
            return Ok(StreamStats { peak: 1, failures: 0 });
        }
        let max_streams = if self.opts.streams.is_some() { initial } else { initial * 4 }.min(MAX_STREAMS);
        let plan = Plan { connector: self.connector.clone(), transfer_id, initial_streams: initial, max_streams };
        let stats = coordinator::run(job, plan, todo, on_done).await?;
        report.streams_peak = stats.peak;
        Ok(stats)
    }
}

/// Open a checkpoint for files big enough to have several ranges. Not being able to (read-only
/// directory, say) costs only the ability to resume.
pub(super) fn open_checkpoint(file: &Path, source: SourceId, plan: &[FileRange]) -> Option<Checkpoint> {
    if plan.len() < 2 {
        return None;
    }
    Checkpoint::open(file, source)
        .inspect_err(|e| tracing::warn!("cannot create checkpoint, transfer will not be resumable: {e}"))
        .ok()
}

pub(super) fn finish_report(report: &mut TransferReport, bytes: u64, start: Instant) {
    let elapsed = start.elapsed();
    report.bytes = bytes;
    report.duration_ms = elapsed.as_millis() as u64;
    report.throughput_mib_s = bytes as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64().max(1e-9);
}
