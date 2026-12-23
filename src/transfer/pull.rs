//! Client side of a download.

use super::coordinator::{Direction, Job};
use super::delta::{self, Signature};
use super::framing::{frame, proto, read_reply, write_frame, Decoder, Encoder, MAX_FILE_SIZE};
use super::push::{
    combine_plan, compare_flags, finish_report, open_checkpoint, record, ALLOW_COMPRESSION, WANT_SIGNATURE,
};
use crate::base::{plan_ranges, FileRange, TransferReport, TransferStatus};
use crate::client::{Client, PullOptions};
use crate::error::TransferError;
use crate::file_io::{apply_metadata, blocking, copy_at, open_part};
use crate::integrity::{hash_file, hash_open_file, hash_parts, Hash};
use crate::paths::{part_path, MAX_PATH_LEN};
use crate::progress::Progress;
use crate::resume::{checkpoint_path, Checkpoint, SourceId};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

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
        let old = std::fs::metadata(local).ok().filter(|m| m.is_file()).map(|m| SourceId::of(&m));
        // Continuing an interrupted transfer takes precedence over using an older version.
        let want_signature = !self.opts.whole_files
            && old.is_some_and(|o| delta::is_worthwhile(o.size, o.size))
            && !checkpoint_path(local).exists();
        let have = old.unwrap_or(SourceId { size: 0, mtime_ns: 0 });
        let mut known: Option<Hash> = None;
        let (mut control, info) = loop {
            let flags =
                compare_flags(opts.skip_unchanged && old.is_some(), opts.always_compare_content, known.is_some())
                    | if want_signature { WANT_SIGNATURE } else { 0 }
                    | if self.opts.compress { ALLOW_COMPRESSION } else { 0 };
            let msg = Encoder::default()
                .str(remote)
                .u8(flags)
                .u64(have.size)
                .u64(have.mtime_ns as u64)
                .raw(&known.unwrap_or_default());
            let mut control = self.acquire().await?;
            write_frame(&mut control, frame::PULL, &msg.0).await?;
            match read_reply(&mut control).await {
                Ok((frame::PULL_SKIP, _)) if old.is_some() => {
                    self.release(control);
                    return Ok(TransferReport {
                        file: remote.to_string(),
                        status: TransferStatus::Skipped,
                        file_size: have.size,
                        transport: self.transport_name(),
                        duration_ms: start.elapsed().as_millis() as u64,
                        ..Default::default()
                    });
                }
                Ok((frame::PULL_COMPARE, _)) if known.is_none() => {
                    self.release(control);
                    let local = local.to_path_buf();
                    known = Some(blocking(move || Ok(hash_file(&local)?.1)).await?);
                }
                Ok((frame::PULL_INFO, p)) => break (control, p),
                Ok(_) => return Err(proto("unexpected reply to PULL")),
                Err(e @ TransferError::RemoteError(_)) => {
                    self.release(control);
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        };
        let (transfer_id, source, mode, signed) = {
            let mut d = Decoder(&info);
            (d.array::<16>()?, SourceId { size: d.u64()?, mtime_ns: d.u64()? as i64 }, d.u16()?, d.u8()? == 1)
        };
        let size = source.size;
        if size > MAX_FILE_SIZE {
            return Err(proto("implausible file size"));
        }
        if let Some(parent) = local.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }

        let part = part_path(local);
        let plan = plan_ranges(size);
        let mut report = TransferReport {
            file: remote.to_string(),
            file_size: size,
            rtt_ms: self.rtt.as_secs_f64() * 1000.0,
            transport: self.transport_name(),
            ..Default::default()
        };
        let (file, existed) = open_part(&part, size)?;
        let file = Arc::new(file);
        let mut hashes: HashMap<u64, Hash> = HashMap::new();
        let mut todo = plan.clone();
        if signed {
            let signature = Signature::read(&mut control, size).await?;
            let (old, new) = (std::fs::File::open(local)?, file.clone());
            let delta = blocking(move || {
                let delta = delta::plan_pull(&old, have.size, &signature)?;
                if let Some(d) = &delta {
                    delta::copy_all(&d.copies, |c| Ok(copy_at(&old, c.src, &new, c.dst, c.len)?))?;
                }
                Ok(delta)
            })
            .await?;
            if let Some(d) = delta {
                todo = d.gaps;
                report.bytes_reused = size - todo.iter().map(FileRange::size).sum::<u64>();
            }
        }
        let is_delta = report.bytes_reused > 0;
        report.ranges_total = todo.len();
        // Without a checkpoint, an interrupted transfer starts again with the old version.
        let mut checkpoint = if is_delta { None } else { open_checkpoint(local, source, &plan) };
        if existed && !is_delta {
            let recorded = checkpoint.as_ref().map(|c| c.completed(&plan)).unwrap_or_default();
            let file = file.clone();
            let verified = blocking(move || {
                let ranges: Vec<_> = recorded.iter().map(|(r, _)| *r).collect();
                let actual = hash_parts(&file, &ranges, size)?;
                Ok(recorded.into_iter().zip(actual).filter(|((_, h), a)| h == a).map(|((r, h), _)| (r.start, h)))
            })
            .await?;
            hashes.extend(verified);
            todo.retain(|r| !hashes.contains_key(&r.start));
            report.ranges_resumed = hashes.len();
        }

        let resumed = size - todo.iter().map(FileRange::size).sum::<u64>();
        let name = local.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let progress = Progress::new(size, &name, self.opts.show_progress);
        progress.add(resumed);
        let job =
            Job { file: file.clone(), size, hash: !is_delta, direction: Direction::Pull, progress: progress.clone() };
        let stats = self
            .move_ranges(&mut control, job, transfer_id, todo, &mut report, |r, h| {
                hashes.insert(r.start, h);
                record(&mut checkpoint, r, h);
            })
            .await;
        progress.finish();
        report.stream_failures = stats?.failures;

        write_frame(&mut control, frame::PULL_DONE, &[]).await?;
        let actual = {
            let file = file.clone();
            blocking(move || {
                let hash = if is_delta { hash_open_file(&file, size)? } else { combine_plan(&plan, &hashes)? };
                file.sync_all()?;
                Ok(hash)
            })
            .await?
        };
        let expected: Hash = match read_reply(&mut control).await? {
            (frame::PULL_DONE, p) => Decoder(&p).array()?,
            _ => return Err(proto("unexpected reply to PULL_DONE")),
        };
        self.release(control);
        checkpoint.map(Checkpoint::delete).transpose()?;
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
