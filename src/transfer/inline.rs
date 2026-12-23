//! Small files, sent whole inside one message.
//!
//! The client sends a batch of requests without waiting for the answers in between, so a batch
//! costs one round trip rather than two per file.

use super::framing::{
    append_frame, frame, proto, read_reply, write_all_timed, Decoder, Encoder, FRAME_HEADER, MAX_CONTROL_FRAME,
};
use crate::base::FileRange;
use crate::base::TransferReport;
use crate::client::Client;
use crate::error::TransferError;
use crate::file_io::{apply_metadata, blocking, mode_of};
use crate::integrity::{hash_part, Hash};
use crate::paths::{part_path, MAX_PATH_LEN};
use crate::resume::SourceId;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Largest file sent this way. Leaves room for the path and metadata in a control frame.
pub const MAX_INLINE: u64 = MAX_CONTROL_FRAME as u64 / 2;

/// First byte of `PUT` and `GET`: more of them follow immediately, and may be answered together.
pub(crate) const MORE: u8 = 1;

/// A whole file in memory.
pub(crate) struct Content {
    pub data: Vec<u8>,
    pub hash: Hash,
    pub mtime_ns: i64,
    pub mode: u16,
}

impl Content {
    /// Read `path`, or return `None` if it is larger than [`MAX_INLINE`].
    pub fn read(path: &Path) -> Result<Option<Self>, TransferError> {
        let file = File::open(path)?;
        let meta = file.metadata()?;
        let mut data = Vec::with_capacity(meta.len().min(MAX_INLINE) as usize);
        // The size may have changed since; what counts is what is read.
        file.take(MAX_INLINE + 1).read_to_end(&mut data)?;
        if data.len() as u64 > MAX_INLINE {
            return Ok(None);
        }
        let hash = *blake3::hash(&data).as_bytes();
        Ok(Some(Self { data, hash, mtime_ns: SourceId::of(&meta).mtime_ns, mode: mode_of(&meta) }))
    }

    pub fn encode(&self, e: Encoder) -> Vec<u8> {
        e.raw(&self.hash).u64(self.mtime_ns as u64).u16(self.mode).raw(&self.data).0
    }

    pub fn decode(mut d: Decoder<'_>) -> Result<Self, TransferError> {
        let (hash, mtime_ns, mode) = (d.array()?, d.u64()? as i64, d.u16()?);
        if d.0.len() as u64 > MAX_INLINE {
            return Err(proto("inline file too large"));
        }
        Ok(Self { hash, mtime_ns, mode, data: d.0.to_vec() })
    }

    /// Write to the partial file of `dest`, and read it back.
    fn write_part(&self, dest: &Path) -> Result<File, TransferError> {
        let part = part_path(dest);
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true).write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_NOFOLLOW).mode(0o600);
        }
        let mut file = match opts.open(&part) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(dest.parent().unwrap_or(Path::new("")))?;
                opts.open(&part)?
            }
            r => r?,
        };
        file.write_all(&self.data)?;
        let size = self.data.len() as u64;
        if hash_part(&file, FileRange::new(0, size), size)? != self.hash {
            return Err(TransferError::IntegrityCheckFailed(format!("{}: content damaged", dest.display())));
        }
        apply_metadata(&file, self.mtime_ns, self.mode);
        Ok(file)
    }
}

/// Store files with the same guarantees as any transfer: each is verified and on disk before it
/// appears under its name. Doing this for many at once lets the file system write them together.
pub(crate) fn store_all(items: Vec<(Content, PathBuf)>) -> Vec<Result<(), TransferError>> {
    let parts: Vec<_> = items.iter().map(|(content, dest)| content.write_part(dest)).collect();
    parts
        .into_iter()
        .zip(&items)
        .map(|(file, (_, dest))| {
            let part = part_path(dest);
            let publish = |file: File| {
                file.sync_all()?;
                drop(file);
                std::fs::rename(&part, dest)
            };
            file.and_then(|f| Ok(publish(f)?)).inspect_err(|_| {
                let _ = std::fs::remove_file(&part);
            })
        })
        .collect()
}

/// One small file to send or fetch.
#[derive(Clone)]
pub(crate) struct Small {
    pub local: PathBuf,
    pub remote: String,
    pub push: bool,
}

/// Outcome per file. `None` if it is undecided and the file has to be transferred individually.
pub(crate) type Outcomes = Vec<Option<Result<TransferReport, TransferError>>>;

impl Client {
    /// Transfer a batch in one round trip. The caller keeps batches small enough that neither side
    /// fills the other's socket buffers while both are writing.
    pub(crate) async fn inline_batch(&mut self, items: Vec<Small>) -> Outcomes {
        let mut out: Outcomes = items.iter().map(|_| None).collect();
        // Network failures leave the rest undecided, and the control stream closed.
        let _ = self.try_inline_batch(&items, &mut out).await;
        out
    }

    async fn try_inline_batch(&mut self, items: &[Small], out: &mut Outcomes) -> Result<(), TransferError> {
        let start = Instant::now();
        let requests = {
            let items = items.to_vec();
            blocking(move || {
                Ok(items
                    .iter()
                    .map(|i| {
                        if i.remote.len() > MAX_PATH_LEN {
                            return Err(TransferError::PathDenied("path too long".into()));
                        }
                        // Until told otherwise, the server waits for more before it acts.
                        let e = Encoder::default().u8(MORE).str(&i.remote);
                        if !i.push {
                            return Ok(Some((frame::GET, e.0, 0)));
                        }
                        Ok(Content::read(&i.local)?.map(|c| (frame::PUT, c.encode(e), c.data.len() as u64)))
                    })
                    .collect::<Vec<_>>())
            })
            .await?
        };
        let mut wire = Vec::new();
        let mut sent = Vec::new();
        let mut last = 0;
        for (i, request) in requests.into_iter().enumerate() {
            match request {
                Ok(Some((ty, payload, size))) => {
                    last = wire.len();
                    append_frame(&mut wire, ty, &payload)?;
                    sent.push((i, size));
                }
                Ok(None) => {} // has grown too large
                Err(e) => out[i] = Some(Err(e)),
            }
        }
        if sent.is_empty() {
            return Ok(());
        }
        wire[last + FRAME_HEADER] = 0;
        let mut control = self.acquire().await?;
        // Even if writing fails, answers to the first requests may have arrived.
        let written = write_all_timed(&mut control, &wire).await;
        let mut received = Vec::new();
        let mut done = Vec::new();
        let answered = async {
            for (i, size) in sent {
                match (read_reply(&mut control).await, items[i].push) {
                    (Ok((frame::PUT_OK, _)), true) => done.push((i, size, Ok(()))),
                    (Ok((frame::GET_TOO_LARGE, _)), false) => {}
                    (Ok((frame::GET_FILE, p)), false) => received.push((i, Content::decode(Decoder(&p))?)),
                    (Ok(_), _) => return Err(proto("unexpected reply to a small file")),
                    (Err(e @ TransferError::RemoteError(_)), _) => done.push((i, size, Err(e))),
                    (Err(e), _) => return Err(e),
                }
            }
            Ok(())
        }
        .await;
        if !received.is_empty() {
            let mut sizes = Vec::new();
            let mut contents = Vec::new();
            for (i, content) in received {
                sizes.push((i, content.data.len() as u64));
                contents.push((content, items[i].local.clone()));
            }
            let stored = blocking(move || Ok(store_all(contents))).await?;
            done.extend(sizes.into_iter().zip(stored).map(|((i, size), r)| (i, size, r)));
        }
        for (i, size, result) in done {
            out[i] = Some(result.map(|()| {
                let elapsed = start.elapsed();
                TransferReport {
                    file: if items[i].push { items[i].local.display().to_string() } else { items[i].remote.clone() },
                    bytes: size,
                    file_size: size,
                    duration_ms: elapsed.as_millis() as u64,
                    throughput_mib_s: size as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64().max(1e-9),
                    streams_initial: 1,
                    streams_peak: 1,
                    rtt_ms: self.rtt.as_secs_f64() * 1000.0,
                    ranges_total: (size > 0) as usize,
                    transport: self.transport_name(),
                    ..Default::default()
                }
            }));
        }
        answered?;
        written?;
        self.release(control);
        Ok(())
    }
}
