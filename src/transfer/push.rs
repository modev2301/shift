//! Client side of an upload.

use super::coordinator::{self, Direction, Job, Plan, StreamStats};
use super::delta::{self, Signature};
use super::framing::{encode_ranges, frame, proto, read_reply, write_frame, BoxStream, Decoder, Encoder};
use super::sender::SendOptions;
use crate::base::{plan_ranges, FileRange, TransferReport, TransferStatus, MIN_RANGE_SIZE};
use crate::client::Client;
use crate::config::MAX_STREAMS;
use crate::error::TransferError;
use crate::file_io::{blocking, mode_of};
use crate::integrity::{combine, hash_open_file, Hash};
use crate::paths::MAX_PATH_LEN;
use crate::progress::Progress;
use crate::resume::{checkpoint_path, Checkpoint, SourceId};
use crate::utils::{initial_streams, is_file_compressible};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

/// Flags of `PUSH` and `PULL`. The hash of the client's file is included; if the server's is
/// identical, nothing needs to be done.
pub(crate) const COMPARE_HASH: u8 = 1;
/// Same, but judge by size and modification time. If only the size is the same, the server asks
/// for the hash.
pub(crate) const COMPARE_QUICK: u8 = 2;
/// With `COMPARE_QUICK`: ask for the hash even if the modification time is the same.
pub(crate) const COMPARE_CONTENT: u8 = 4;
/// Send the signature of the server's version, if there is one worth comparing with.
pub(crate) const WANT_SIGNATURE: u8 = 8;
/// `PULL` only: data may be compressed.
pub(crate) const ALLOW_COMPRESSION: u8 = 16;

#[derive(Debug, Clone, Copy, Default)]
pub struct PushOptions {
    /// Skip the transfer if the file at the destination is up to date: it has the same size and
    /// either the same modification time or the same content.
    pub skip_unchanged: bool,
    /// Do not trust modification times.
    pub always_compare_content: bool,
    /// The file's hash, if already computed.
    pub known_hash: Option<Hash>,
}

/// The `COMPARE_*` flags to use.
pub(super) fn compare_flags(skip_unchanged: bool, always_content: bool, hash_known: bool) -> u8 {
    match (skip_unchanged, hash_known, always_content) {
        (false, ..) => 0,
        (_, true, _) => COMPARE_HASH,
        (_, _, true) => COMPARE_QUICK | COMPARE_CONTENT,
        _ => COMPARE_QUICK,
    }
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
            blocking(move || hash_open_file(&f, size))
        };

        let plan = plan_ranges(size);
        // Continuing an interrupted transfer takes precedence over using an older version.
        let mut checkpoint = if checkpoint_path(local).exists() { open_checkpoint(local, source, &plan) } else { None };
        let done = checkpoint.as_ref().map(|c| c.completed(&plan)).unwrap_or_default();
        let want_signature = !self.opts.whole_files && done.is_empty() && delta::is_worthwhile(size, size);

        let mut report = TransferReport {
            file: local.display().to_string(),
            file_size: size,
            rtt_ms: self.rtt.as_secs_f64() * 1000.0,
            transport: self.transport_name(),
            ..Default::default()
        };
        let mut known = opts.known_hash;
        let (mut control, ready) = loop {
            let flags = compare_flags(opts.skip_unchanged, opts.always_compare_content, known.is_some())
                | if want_signature { WANT_SIGNATURE } else { 0 };
            let msg = Encoder::default()
                .str(remote)
                .u64(size)
                .u8(flags)
                .raw(&known.unwrap_or_default())
                .u64(source.mtime_ns as u64)
                .u16(mode_of(&meta));
            let mut control = self.acquire().await?;
            write_frame(&mut control, frame::PUSH, &msg.0).await?;
            match read_reply(&mut control).await {
                Ok((frame::PUSH_SKIP, _)) => {
                    self.release(control);
                    // The checkpoint of an earlier attempt is of no more use.
                    let _ = crate::resume::delete_checkpoint(local);
                    report.status = TransferStatus::Skipped;
                    report.duration_ms = start.elapsed().as_millis() as u64;
                    return Ok(report);
                }
                Ok((frame::PUSH_COMPARE, _)) if known.is_none() => {
                    self.release(control);
                    known = Some(hash_all().await?);
                }
                Ok((frame::PUSH_READY, p)) => break (control, p),
                Ok(_) => return Err(proto("unexpected reply to PUSH")),
                Err(e @ TransferError::RemoteError(_)) => {
                    // The server refused this file but remains in sync.
                    self.release(control);
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        };
        let (transfer_id, has_partial, signed_size) = {
            let mut d = Decoder(&ready);
            (d.array::<16>()?, d.u8()? == 1, d.u64()?)
        };

        let mut hashes: HashMap<u64, Hash> = HashMap::new();
        let mut todo = plan.clone();
        let mut whole_hash = None;
        if signed_size > 0 {
            let signature = Signature::read(&mut control, signed_size).await?;
            let file = file.clone();
            let (delta, hash) = blocking(move || delta::plan_push(&file, size, &signature)).await?;
            whole_hash = Some(hash);
            if let Some(d) = delta {
                delta::request_copies(&mut control, &d.copies).await?;
                todo = d.gaps;
                report.bytes_reused = size - todo.iter().map(FileRange::size).sum::<u64>();
            }
        }
        let is_delta = report.bytes_reused > 0;
        report.ranges_total = todo.len();
        if is_delta {
            // The old version stays in place, so another attempt can start with it again.
            checkpoint.take().map(Checkpoint::delete).transpose()?;
        } else if checkpoint.is_none() {
            checkpoint = open_checkpoint(local, source, &plan);
        }
        if let Some(cp) = checkpoint.as_mut().filter(|_| !done.is_empty()) {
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
            hashes.extend(good.iter().map(|((r, h), _)| (r.start, *h)));
            todo.retain(|r| !hashes.contains_key(&r.start));
            report.ranges_resumed = plan.len() - todo.len();
        }

        let name = local.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let progress = Progress::new(size, &name, self.opts.show_progress);
        let resumed = size - todo.iter().map(FileRange::size).sum::<u64>();
        progress.add(resumed);
        let send = SendOptions::new(self.opts.chunk_size, self.opts.compress && is_file_compressible(local));
        let job = Job {
            file: file.clone(),
            size,
            hash: !is_delta,
            direction: Direction::Push(send),
            progress: progress.clone(),
        };
        let stats = self
            .move_ranges(&mut control, job, transfer_id, todo, &mut report, |r, h| {
                hashes.insert(r.start, h);
                record(&mut checkpoint, r, h);
            })
            .await;
        progress.finish();
        report.stream_failures = stats?.failures;

        let hash = if SourceId::of(&file.metadata()?) != source {
            // Ranges may stem from different versions. Fails below unless only data was appended.
            hash_all().await?
        } else if let (true, Some(hash)) = (is_delta, whole_hash) {
            hash
        } else {
            combine_plan(&plan, &hashes)?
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
        control: &mut BoxStream,
        job: Job,
        transfer_id: [u8; 16],
        todo: Vec<FileRange>,
        report: &mut TransferReport,
        mut on_done: impl FnMut(FileRange, Hash) + Send,
    ) -> Result<StreamStats, TransferError> {
        let bytes = todo.iter().map(FileRange::size).sum::<u64>();
        let initial = match self.opts.streams {
            Some(n) => n.clamp(1, MAX_STREAMS),
            // One stream is enough for a few scattered changes.
            None if bytes <= MIN_RANGE_SIZE => 1,
            None => initial_streams(bytes, report.rtt_ms),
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

/// The hash of the whole file, from those of all its ranges.
pub(super) fn combine_plan(plan: &[FileRange], hashes: &HashMap<u64, Hash>) -> Result<Hash, TransferError> {
    let parts: Option<Vec<Hash>> = plan.iter().map(|r| hashes.get(&r.start).copied()).collect();
    Ok(combine(&parts.ok_or_else(|| proto("not all ranges were transferred"))?))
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

pub(super) fn record(checkpoint: &mut Option<Checkpoint>, range: FileRange, hash: Hash) {
    if let Some(Err(e)) = checkpoint.as_mut().map(|cp| cp.record(range, hash)) {
        tracing::warn!("cannot update checkpoint, resume may be incomplete: {e}");
    }
}

pub(super) fn finish_report(report: &mut TransferReport, bytes: u64, start: Instant) {
    let elapsed = start.elapsed();
    report.bytes = bytes;
    report.duration_ms = elapsed.as_millis() as u64;
    report.throughput_mib_s = bytes as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64().max(1e-9);
}
