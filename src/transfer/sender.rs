//! Sending file ranges. Used by the client for push and by the server for pull.

use super::framing::{write_data, DEFAULT_CHUNK, MAX_CHUNK, MIN_CHUNK};
use crate::base::FileRange;
use crate::compression::compress_if_worthwhile;
use crate::error::TransferError;
use crate::file_io::{blocking, read_exact_at};
use crate::integrity::{Hash, PartHasher};
use std::fs::File;
use std::sync::Arc;
use tokio::io::{AsyncWrite, AsyncWriteExt};

#[derive(Debug, Clone, Copy)]
pub struct SendOptions {
    pub chunk_size: usize,
    pub compress: bool,
}

impl SendOptions {
    pub fn new(chunk_size: Option<usize>, compress: bool) -> Self {
        Self { chunk_size: chunk_size.unwrap_or(DEFAULT_CHUNK).clamp(MIN_CHUNK, MAX_CHUNK), compress }
    }
}

struct Chunk {
    buf: Vec<u8>,
    len: usize,
    compressed: Option<Vec<u8>>,
    hasher: Option<PartHasher>,
}

/// Send `range` of `file`. With `hasher`, returns the hash of its content.
pub async fn send_range<W: AsyncWrite + Unpin>(
    w: &mut W,
    file: &Arc<File>,
    range: FileRange,
    opts: SendOptions,
    mut hasher: Option<PartHasher>,
    mut on_sent: impl FnMut(u64),
) -> Result<Option<Hash>, TransferError> {
    // Buffer and hasher travel to the blocking thread and back, so neither is copied per chunk.
    let mut buf = vec![0u8; range.size().min(opts.chunk_size as u64) as usize];
    let mut offset = range.start;
    while offset < range.end {
        let len = (range.end - offset).min(buf.len() as u64) as usize;
        let file = file.clone();
        let chunk = blocking(move || {
            read_exact_at(&file, &mut buf[..len], offset).map_err(|e| match e.kind() {
                std::io::ErrorKind::UnexpectedEof => {
                    TransferError::IntegrityCheckFailed("source file shrank during transfer".into())
                }
                _ => e.into(),
            })?;
            if let Some(h) = &mut hasher {
                h.update(&buf[..len]);
            }
            let compressed = if opts.compress { compress_if_worthwhile(&buf[..len]) } else { None };
            Ok(Chunk { buf, len, compressed, hasher })
        })
        .await?;
        let body = chunk.compressed.as_deref().unwrap_or(&chunk.buf[..chunk.len]);
        write_data(w, offset, chunk.len, chunk.compressed.is_some(), body).await?;
        offset += len as u64;
        on_sent(len as u64);
        (buf, hasher) = (chunk.buf, chunk.hasher);
    }
    w.flush().await.map_err(|e| TransferError::NetworkError(e.to_string()))?;
    Ok(hasher.map(PartHasher::finish))
}
