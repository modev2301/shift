//! Receiving file data. Used by the server for push and by the client for pull.

use super::framing::{proto, read_data, DataHeader};
use crate::base::FileRange;
use crate::compression::decompress_into;
use crate::error::TransferError;
use crate::file_io::{blocking, write_all_at};
use tokio::io::AsyncRead;

/// Reusable buffers of one receiving stream.
#[derive(Default)]
pub struct Buffers {
    wire: Vec<u8>,
    raw: Vec<u8>,
}

/// Receive one data frame (whose header announced `len`) and hand its content to `write` on a
/// blocking thread. The frame must lie within `allowed`.
pub async fn receive_chunk<R, F, T>(
    r: &mut R,
    len: usize,
    allowed: FileRange,
    bufs: &mut Buffers,
    write: F,
) -> Result<(DataHeader, T), TransferError>
where
    R: AsyncRead + Unpin,
    F: FnOnce(&[u8], u64) -> Result<T, TransferError> + Send + 'static,
    T: Send + 'static,
{
    let header = read_data(r, len, allowed, &mut bufs.wire).await?;
    let mut b = std::mem::take(bufs);
    let (b, out) = blocking(move || {
        let data = if header.compressed {
            decompress_into(&b.wire[..header.wire_len], header.raw_len, &mut b.raw)?;
            if b.raw.len() != header.raw_len {
                return Err(proto("compressed chunk has the wrong size"));
            }
            &b.raw[..]
        } else {
            &b.wire[..header.wire_len]
        };
        let out = write(data, header.offset)?;
        Ok((b, out))
    })
    .await?;
    *bufs = b;
    Ok((header, out))
}

/// Write a chunk to `file`.
pub fn write_to(file: std::sync::Arc<std::fs::File>) -> impl FnOnce(&[u8], u64) -> Result<(), TransferError> + Send {
    move |data, offset| Ok(write_all_at(&file, data, offset)?)
}
