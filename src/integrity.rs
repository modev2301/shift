//! BLAKE3 hashing.
//!
//! A file's identity is always the plain BLAKE3 of its bytes, which does not depend on how the
//! file was split for transfer. BLAKE3 is a hash tree, though, and ranges are chosen to be subtrees
//! of it: their hashes combine into that of the file. So hashing each range once, whenever it
//! happens to pass by, is enough.

use crate::base::{plan_ranges, FileRange};
use crate::error::TransferError;
use crate::file_io::read_exact_at;
use blake3::hazmat::{merge_subtrees_non_root, merge_subtrees_root, HasherExt, Mode};
use rayon::prelude::*;
use std::fs::File;
use std::path::Path;

pub const BLAKE3_LEN: usize = 32;
pub type Hash = [u8; BLAKE3_LEN];

/// Unit of parallel hashing. A power of two, as every subtree has to be.
const PIECE: u64 = 1024 * 1024;
const READ_SIZE: usize = 256 * 1024;

/// Hashes one part of a file of `size` bytes. All parts of a file have to have the same
/// power-of-two size of at least 1 KiB, except for the last, which may be shorter.
pub struct PartHasher {
    hasher: blake3::Hasher,
    is_whole_file: bool,
}

impl PartHasher {
    pub fn new(part: FileRange, size: u64) -> Self {
        let mut hasher = blake3::Hasher::new();
        let is_whole_file = part.size() == size;
        if !is_whole_file {
            hasher.set_input_offset(part.start);
        }
        Self { hasher, is_whole_file }
    }

    pub fn update(&mut self, data: &[u8]) {
        self.hasher.update(data);
    }

    pub fn finish(self) -> Hash {
        if self.is_whole_file {
            *self.hasher.finalize().as_bytes()
        } else {
            self.hasher.finalize_non_root()
        }
    }
}

/// The hash of a file, from the hashes of all its parts in order.
pub fn combine(parts: &[Hash]) -> Hash {
    // The left side of each node is the largest power of two of parts that leaves something right.
    fn split(parts: &[Hash]) -> (Hash, Hash) {
        let (left, right) = parts.split_at(parts.len().next_power_of_two() / 2);
        (node(left), node(right))
    }
    fn node(parts: &[Hash]) -> Hash {
        if let [one] = parts {
            return *one;
        }
        let (left, right) = split(parts);
        merge_subtrees_non_root(&left, &right, Mode::Hash)
    }
    match parts {
        [] => *blake3::hash(b"").as_bytes(),
        [one] => *one,
        _ => {
            let (left, right) = split(parts);
            *merge_subtrees_root(&left, &right, Mode::Hash).as_bytes()
        }
    }
}

/// Hash one part of an open file. Fails if the file has become shorter.
pub fn hash_part(file: &File, part: FileRange, size: u64) -> Result<Hash, TransferError> {
    hash_part_with(&mut Vec::new(), file, part, size)
}

fn hash_part_with(buf: &mut Vec<u8>, file: &File, part: FileRange, size: u64) -> Result<Hash, TransferError> {
    buf.resize(part.size().min(READ_SIZE as u64) as usize, 0);
    let mut hasher = PartHasher::new(part, size);
    let mut offset = part.start;
    while offset < part.end {
        let n = (part.end - offset).min(buf.len() as u64) as usize;
        read_exact_at(file, &mut buf[..n], offset)?;
        hasher.update(&buf[..n]);
        offset += n as u64;
    }
    Ok(hasher.finish())
}

/// Hash several parts on all CPUs.
pub fn hash_parts(file: &File, parts: &[FileRange], size: u64) -> Result<Vec<Hash>, TransferError> {
    parts.par_iter().map_init(Vec::new, |buf, part| hash_part_with(buf, file, *part, size)).collect()
}

/// Hash the first `size` bytes of an open file, on all CPUs.
pub fn hash_open_file(file: &File, size: u64) -> Result<Hash, TransferError> {
    if size > PIECE * 1024 {
        // Bounds the list of hashes.
        return Ok(combine(&hash_parts(file, &plan_ranges(size), size)?));
    }
    let pieces: Vec<_> =
        (0..size.div_ceil(PIECE)).map(|i| FileRange::new(i * PIECE, ((i + 1) * PIECE).min(size))).collect();
    Ok(combine(&hash_parts(file, &pieces, size)?))
}

pub fn hash_file(path: &Path) -> Result<(u64, Hash), TransferError> {
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    Ok((size, hash_open_file(&file, size)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::base::MIN_RANGE_SIZE;

    #[test]
    fn matches_reference_however_it_is_split() {
        const MIB: usize = 1024 * 1024;
        let mut data = vec![0u8; 50 * MIB + 77];
        blake3::Hasher::new().finalize_xof().fill(&mut data);
        let f = tempfile::tempfile().unwrap();
        crate::file_io::write_all_at(&f, &data, 0).unwrap();
        let range = MIN_RANGE_SIZE as usize;
        for size in [0, 1, 1024, MIB, MIB + 1, 5 * MIB, range, range + 1, 2 * range, 3 * range, data.len()] {
            let expected = *blake3::hash(&data[..size]).as_bytes();
            assert_eq!(hash_open_file(&f, size as u64).unwrap(), expected, "{size}");
            let plan = plan_ranges(size as u64);
            assert_eq!(combine(&hash_parts(&f, &plan, size as u64).unwrap()), expected, "{size}");
        }
        assert!(hash_open_file(&f, data.len() as u64 + 1).is_err());
    }
}
