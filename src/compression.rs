//! LZ4 chunk compression.

use crate::error::TransferError;
use std::io::{Read, Write};

/// Chunks smaller than this are never worth compressing.
const MIN_COMPRESS_LEN: usize = 1024;

fn err(e: impl std::fmt::Display) -> TransferError {
    TransferError::CompressionError(e.to_string())
}

pub fn compress(data: &[u8]) -> Result<Vec<u8>, TransferError> {
    let mut encoder = lz4::EncoderBuilder::new().level(1).build(Vec::new()).map_err(err)?;
    encoder.write_all(data).map_err(err)?;
    let (out, result) = encoder.finish();
    result.map_err(err)?;
    Ok(out)
}

/// Compress once, returning the output only if it saves at least 10%.
pub fn compress_if_worthwhile(data: &[u8]) -> Option<Vec<u8>> {
    if data.len() < MIN_COMPRESS_LEN {
        return None;
    }
    compress(data).ok().filter(|c| c.len() < data.len() / 10 * 9)
}

/// Decompress into `out`, failing if the result would exceed `max_size` bytes.
pub fn decompress_into(compressed: &[u8], max_size: usize, out: &mut Vec<u8>) -> Result<(), TransferError> {
    out.clear();
    let decoder = lz4::Decoder::new(compressed).map_err(err)?;
    decoder.take(max_size as u64 + 1).read_to_end(out).map_err(err)?;
    if out.len() > max_size {
        return Err(TransferError::CompressionError(format!(
            "decompressed data exceeds declared size of {max_size} bytes"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let data = b"shift ".repeat(1000);
        let c = compress_if_worthwhile(&data).unwrap();
        let mut out = Vec::new();
        decompress_into(&c, data.len(), &mut out).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn skips_small_and_incompressible() {
        assert!(compress_if_worthwhile(&[0; 100]).is_none());
        let noise = crate::auth::random_bytes::<4096>().unwrap();
        assert!(compress_if_worthwhile(&noise).is_none());
    }

    #[test]
    fn bomb_is_stopped_at_the_limit() {
        let bomb = compress(&vec![0u8; 64 << 20]).unwrap();
        let mut out = Vec::new();
        assert!(decompress_into(&bomb, 4096, &mut out).is_err());
        assert!(out.capacity() < 1 << 20, "must not inflate the whole bomb");
    }
}
