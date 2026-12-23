//! BLAKE3 hashing.
//!
//! A file's identity is always the plain BLAKE3 of its bytes, which does not depend on how the
//! file was split for transfer. Range hashes exist only to verify partial files on resume.

use crate::error::TransferError;
use crate::file_io::read_exact_at;
use std::fs::File;
use std::path::Path;

pub const BLAKE3_LEN: usize = 32;
pub type Hash = [u8; BLAKE3_LEN];

const BUF_SIZE: usize = 4 * 1024 * 1024;

/// Hash `start..end` of an open file. Fails if the file is shorter than `end`.
pub fn hash_range(file: &File, start: u64, end: u64) -> Result<Hash, TransferError> {
    let mut hasher = blake3::Hasher::new();
    let mut offset = start;
    let mut buf = vec![0u8; end.saturating_sub(start).min(BUF_SIZE as u64) as usize];
    while offset < end {
        let n = (end - offset).min(buf.len() as u64) as usize;
        read_exact_at(file, &mut buf[..n], offset)?;
        // Threads only pay for themselves on large inputs.
        if n >= 1024 * 1024 {
            hasher.update_rayon(&buf[..n]);
        } else {
            hasher.update(&buf[..n]);
        }
        offset += n as u64;
    }
    Ok(*hasher.finalize().as_bytes())
}

pub fn hash_file(path: &Path) -> Result<(u64, Hash), TransferError> {
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    Ok((size, hash_range(&file, 0, size)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_reference() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("f");
        let data: Vec<u8> = (0..9_000_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&p, &data).unwrap();
        assert_eq!(hash_file(&p).unwrap(), (data.len() as u64, *blake3::hash(&data).as_bytes()));
        let f = File::open(&p).unwrap();
        assert_eq!(hash_range(&f, 7, 5000).unwrap(), *blake3::hash(&data[7..5000]).as_bytes());
        assert!(hash_range(&f, 0, data.len() as u64 + 1).is_err());
    }
}
