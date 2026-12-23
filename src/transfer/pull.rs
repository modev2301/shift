//! Client side of a download.

use super::coordinator::{Direction, Job};
use super::delta::{self, NewIs};
use super::framing::{frame, proto, read_reply, write_frame, Decoder, Encoder, MAX_FILE_SIZE};
use super::push::{finish_report, open_checkpoint};
use crate::base::{plan_ranges, FileRange, TransferReport, TransferStatus};
use crate::client::{Client, PullOptions};
use crate::error::TransferError;
use crate::file_io::{apply_metadata, blocking, open_part, write_all_at};
use crate::integrity::{hash_file, hash_range, Hash};
use crate::paths::{part_path, MAX_PATH_LEN};
use crate::progress::Progress;
use crate::resume::{Checkpoint, SourceId};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

/// Flags of `PULL`.
pub(crate) const PULL_COMPRESS: u8 = 1;
/// The client's copy is described; the server may answer that it is identical.
pub(crate) const PULL_CHECK: u8 = 2;

impl Client {
    /// Download `remote` to the file `local`, resuming an earlier partial download if possible.
    pub async fn pull(&mut self, remote: &str, local: &Path) -> Result<TransferReport, TransferError> {
        self.pull_with(remote, local, PullOptions::default()).await
    }

    pub async fn pull_with(
        &mut self,
        remote: &str,
        local: &Path,
        opts: PullOptions,
    ) -> Result<TransferReport, TransferError> {
        if remote.len() > MAX_PATH_LEN {
            return Err(TransferError::PathDenied("path too long".into()));
        }
        let start = Instant::now();
        let have = if opts.skip_unchanged && local.is_file() {
            let local = local.to_path_buf();
            Some(blocking(move || hash_file(&local)).await?)
        } else {
            None
        };
        let flags = if self.opts.compress { PULL_COMPRESS } else { 0 } | if have.is_some() { PULL_CHECK } else { 0 };
        let (have_size, have_hash) = have.unwrap_or_default();
        let mut control = self.acquire().await?;
        let msg = Encoder::default().str(remote).u8(flags).u64(have_size).raw(&have_hash);
        write_frame(&mut control, frame::PULL, &msg.0).await?;
        let (transfer_id, source, mode) = match read_reply(&mut control).await {
            Ok((frame::PULL_SKIP, _)) if have.is_some() => {
                self.release(control);
                return Ok(TransferReport {
                    file: remote.to_string(),
                    status: TransferStatus::Skipped,
                    file_size: have_size,
                    transport: self.transport_name(),
                    duration_ms: start.elapsed().as_millis() as u64,
                    ..Default::default()
                });
            }
            Ok((frame::PULL_INFO, p)) => {
                let mut d = Decoder(&p);
                (d.array::<16>()?, SourceId { size: d.u64()?, mtime_ns: d.u64()? as i64 }, d.u16()?)
            }
            Ok(_) => return Err(proto("unexpected reply to PULL")),
            Err(e @ TransferError::RemoteError(_)) => {
                self.release(control);
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        let size = source.size;
        if size > MAX_FILE_SIZE {
            return Err(proto("implausible file size"));
        }
        if let Some(parent) = local.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }

        let plan = plan_ranges(size);
        let part = part_path(local);
        let mut checkpoint = open_checkpoint(local, source, &plan);
        let recorded = checkpoint.as_ref().map(|c| c.completed(&plan)).unwrap_or_default();
        let (file, verified) = {
            let part = part.clone();
            blocking(move || {
                let (file, existed) = open_part(&part, size)?;
                let mut ok = std::collections::HashSet::new();
                for (r, h) in recorded.iter().filter(|_| existed) {
                    if hash_range(&file, r.start, r.end)? == *h {
                        ok.insert(r.start);
                    }
                }
                Ok((Arc::new(file), ok))
            })
            .await?
        };
        let mut todo: Vec<FileRange> = plan.iter().copied().filter(|r| !verified.contains(&r.start)).collect();
        let mut reused = 0;
        let old =
            std::fs::File::open(local).ok().and_then(|f| Some((f.metadata().ok().filter(|m| m.is_file())?.len(), f)));
        if let Some((old_size, old)) = old.filter(|(old_size, _)| {
            verified.is_empty() && delta::is_worth_trying(self.opts.delta, self.rtt, size, *old_size)
        }) {
            let old = Arc::new(old);
            if let Some(d) = delta::compare(&mut control, old.clone(), old_size, size, NewIs::Remote).await? {
                let file = file.clone();
                blocking(move || delta::copy_ranges(&old, &d.copies, |data, at| Ok(write_all_at(&file, data, at)?)))
                    .await?;
                todo = d.gaps;
                reused = size - todo.iter().map(FileRange::size).sum::<u64>();
                checkpoint.take().map(Checkpoint::delete).transpose()?;
            }
        }
        let resumed = size - todo.iter().map(FileRange::size).sum::<u64>();

        let mut report = TransferReport {
            file: remote.to_string(),
            file_size: size,
            rtt_ms: self.rtt.as_secs_f64() * 1000.0,
            transport: self.transport_name(),
            ranges_total: if reused > 0 { todo.len() } else { plan.len() },
            bytes_reused: reused,
            ranges_resumed: verified.len(),
            ..Default::default()
        };
        let name = local.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let progress = Progress::new(size, &name, self.opts.show_progress);
        progress.add(resumed);
        let job = Job { file: file.clone(), direction: Direction::Pull, progress: progress.clone() };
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

        write_frame(&mut control, frame::PULL_DONE, &[]).await?;
        let actual = {
            let file = file.clone();
            blocking(move || {
                file.sync_all()?;
                hash_range(&file, 0, size)
            })
            .await?
        };
        let expected: Hash = match read_reply(&mut control).await? {
            (frame::PULL_DONE, p) => Decoder(&p).array()?,
            _ => return Err(proto("unexpected reply to PULL_DONE")),
        };
        self.release(control);
        if let Some(cp) = checkpoint {
            cp.delete()?;
        }
        if actual != expected {
            return Err(TransferError::IntegrityCheckFailed(format!(
                "{remote}: content changed during transfer; run again"
            )));
        }
        apply_metadata(&file, source.mtime_ns, mode);
        drop(file);
        std::fs::rename(&part, local)?;
        finish_report(&mut report, progress.done() - resumed, start);
        Ok(report)
    }
}
