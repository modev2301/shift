//! Client side of a download.

use super::coordinator::{Direction, Job};
use super::framing::{frame, proto, read_reply, write_frame, Decoder, Encoder, MAX_FILE_SIZE};
use super::push::{finish_report, open_checkpoint};
use crate::base::{plan_ranges, FileRange, TransferReport};
use crate::client::Client;
use crate::error::TransferError;
use crate::file_io::{blocking, open_part};
use crate::integrity::{hash_range, Hash};
use crate::paths::{part_path, MAX_PATH_LEN};
use crate::progress::Progress;
use crate::resume::SourceId;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

impl Client {
    /// Download `remote` to the file `local`, resuming an earlier partial download if possible.
    pub async fn pull(&mut self, remote: &str, local: &Path) -> Result<TransferReport, TransferError> {
        if remote.len() > MAX_PATH_LEN {
            return Err(TransferError::PathDenied("path too long".into()));
        }
        let start = Instant::now();
        let mut control = self.acquire().await?;
        write_frame(&mut control, frame::PULL, &Encoder::default().str(remote).u8(self.opts.compress as u8).0).await?;
        let (transfer_id, source) = match read_reply(&mut control).await {
            Ok((frame::PULL_INFO, p)) => {
                let mut d = Decoder(&p);
                (d.array::<16>()?, SourceId { size: d.u64()?, mtime_ns: d.u64()? as i64 })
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
        let todo: Vec<FileRange> = plan.iter().copied().filter(|r| !verified.contains(&r.start)).collect();
        let resumed = size - todo.iter().map(FileRange::size).sum::<u64>();

        let mut report = TransferReport {
            file: remote.to_string(),
            file_size: size,
            rtt_ms: self.rtt.as_secs_f64() * 1000.0,
            transport: self.transport_name().await,
            ranges_total: plan.len(),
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
        drop(file);
        std::fs::rename(&part, local)?;
        finish_report(&mut report, progress.done() - resumed, start);
        Ok(report)
    }
}
