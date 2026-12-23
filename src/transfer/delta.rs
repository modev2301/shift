//! Sending only what changed, when the receiver has an older version of a file.
//!
//! One side, which can be either, describes its version as a *signature*: a pair of hashes for
//! every block. The other searches its own version for these blocks, at any position. Known blocks
//! are copied locally and the rest is transferred as ordinary ranges.
//!
//! The search is cheap where nothing changed: after a match, the next block is expected right
//! behind it, and one hash confirms that. Only where this fails does it look at every byte, with a
//! rolling hash of 64 bytes to spot the beginning of a block.
//!
//! The result is verified by the hash of the whole file like every transfer, so none of this is
//! trusted for correctness.

use super::framing::{frame, proto, read_reply, write_frame, BoxStream, Decoder, Encoder, MAX_CONTROL_FRAME};
use crate::base::{FileRange, MIN_RANGE_SIZE};
use crate::error::TransferError;
use crate::file_io::read_exact_at;
use crate::integrity::{combine, Hash, PartHasher};
use rayon::prelude::*;
use std::collections::HashMap;
use std::fs::File;
use std::sync::OnceLock;

/// Below this, comparing costs more than sending.
const MIN_SIZE: u64 = 1024 * 1024;
/// Use the old version only if it provides at least 1/8 of the new one.
const MIN_GAIN: u64 = 8;

const MIN_BLOCK: u64 = 64 * 1024;
const MAX_BLOCK: u64 = 1024 * 1024;
/// Bounds the size of a signature, and so the files for which this is available (4 TiB).
const MAX_BLOCKS: u64 = 4 * 1024 * 1024;
/// Unit of parallel work, and how many of them are held in memory at once.
const SEGMENT: u64 = 4 * 1024 * 1024;
const PARALLEL_SEGMENTS: usize = 8;

/// Bytes at the start of a block that the rolling hash covers.
const WINDOW: usize = 64;
const STRONG_LEN: usize = 12;
type Strong = [u8; STRONG_LEN];
const SIGNATURE_ENTRY: usize = 4 + STRONG_LEN;
const COPY_ENTRY: usize = 3 * 8;

/// Copy `len` bytes from `src` in the old version to `dst` in the new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Copy {
    pub dst: u64,
    pub src: u64,
    pub len: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Delta {
    pub copies: Vec<Copy>,
    /// What has to be transferred.
    pub gaps: Vec<FileRange>,
}

pub(crate) fn is_worthwhile(a: u64, b: u64) -> bool {
    a.min(b) >= MIN_SIZE && a.max(b) / MAX_BLOCK <= MAX_BLOCKS
}

/// Both sides derive this from the size of the file described by the signature.
fn block_size(size: u64) -> u64 {
    (size / 32768).next_power_of_two().clamp(MIN_BLOCK, MAX_BLOCK)
}

// ---- hashes ----

fn gear() -> &'static [u64; 256] {
    static TABLE: OnceLock<[u64; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut bytes = [0u8; 2048];
        blake3::Hasher::new().update(b"shift gear table").finalize_xof().fill(&mut bytes);
        std::array::from_fn(|i| u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes")))
    })
}

/// Rolling hash. Each byte is shifted out after 64 more, so it covers exactly a window.
#[inline(always)]
fn roll(h: u64, byte: u8, table: &[u64; 256]) -> u64 {
    (h << 1).wrapping_add(table[byte as usize])
}

fn weak_hash(block: &[u8]) -> u32 {
    let table = gear();
    (block.iter().take(WINDOW).fold(0, |h, b| roll(h, *b, table)) >> 32) as u32
}

fn strong_hash(block: &[u8]) -> Strong {
    blake3::hash(block).as_bytes()[..STRONG_LEN].try_into().expect("shorter than a hash")
}

/// Process a file in segments on several CPUs, in order. `read_past` bytes behind each segment are
/// provided as well. Also computes the hash of the file.
fn for_segments<T: Send>(
    file: &File,
    size: u64,
    read_past: u64,
    work: impl Fn(u64, &[u8]) -> T + Sync,
    mut done: impl FnMut(T) -> Result<(), TransferError>,
) -> Result<Hash, TransferError> {
    let segments: Vec<_> =
        (0..size.div_ceil(SEGMENT)).map(|i| FileRange::new(i * SEGMENT, ((i + 1) * SEGMENT).min(size))).collect();
    let mut hashes = Vec::with_capacity(segments.len());
    // Reused, because faulting in new memory takes longer than hashing.
    let mut buffers = vec![Vec::new(); PARALLEL_SEGMENTS];
    for group in segments.chunks(PARALLEL_SEGMENTS) {
        let results: Vec<(T, Hash)> = group
            .par_iter()
            .zip(buffers.par_iter_mut())
            .map(|(segment, buf): (_, &mut Vec<u8>)| {
                buf.resize(((segment.end + read_past).min(size) - segment.start) as usize, 0);
                read_exact_at(file, buf, segment.start)?;
                let mut hasher = PartHasher::new(*segment, size);
                hasher.update(&buf[..segment.size() as usize]);
                Ok((work(segment.start, buf), hasher.finish()))
            })
            .collect::<Result<_, TransferError>>()?;
        for (result, hash) in results {
            done(result)?;
            hashes.push(hash);
        }
    }
    Ok(combine(&hashes))
}

// ---- signatures ----

/// Describe a file. The signature is passed to `emit` in pieces. Returns the file's hash.
pub(crate) fn sign(
    file: &File,
    size: u64,
    emit: impl FnMut(Vec<u8>) -> Result<(), TransferError>,
) -> Result<Hash, TransferError> {
    let block = block_size(size) as usize;
    let describe = |_, data: &[u8]| {
        let mut out = Vec::with_capacity(data.len().div_ceil(block) * SIGNATURE_ENTRY);
        for b in data.chunks(block) {
            out.extend_from_slice(&weak_hash(b).to_le_bytes());
            out.extend_from_slice(&strong_hash(b));
        }
        out
    };
    for_segments(file, size, 0, describe, emit)
}

pub(crate) struct Signature {
    size: u64,
    block: u64,
    weak: Vec<u32>,
    strong: Vec<Strong>,
}

impl Signature {
    fn new(size: u64) -> Self {
        Self { size, block: block_size(size), weak: Vec::new(), strong: Vec::new() }
    }

    fn add(&mut self, payload: &[u8]) -> Result<(), TransferError> {
        let mut d = Decoder(payload);
        while !d.is_empty() {
            self.weak.push(u32::from_le_bytes(d.array()?));
            self.strong.push(d.array()?);
        }
        if self.weak.len() as u64 > self.size.div_ceil(self.block) {
            return Err(proto("signature too long"));
        }
        Ok(())
    }

    fn is_complete(&self) -> bool {
        self.weak.len() as u64 == self.size.div_ceil(self.block)
    }

    fn block_len(&self, i: usize) -> usize {
        self.block.min(self.size - i as u64 * self.block) as usize
    }

    /// Client side: read the signature of the server's file, which has `size` bytes.
    pub async fn read(control: &mut BoxStream, size: u64) -> Result<Self, TransferError> {
        let mut signature = Self::new(size);
        while !signature.is_complete() {
            match read_reply(control).await? {
                (frame::SIGNATURE, p) if !p.is_empty() => signature.add(&p)?,
                _ => return Err(proto("expected a signature")),
            }
        }
        Ok(signature)
    }
}

// ---- searching ----

/// Block `block` of the signature was found at `offset` of the local file.
struct Found {
    offset: u64,
    block: usize,
}

struct Index<'a> {
    signature: &'a Signature,
    /// One of the blocks with this content.
    by_strong: HashMap<Strong, usize>,
    by_weak: HashMap<u32, usize>,
    /// Which leading bits of weak hashes exist, to rule out most positions quickly.
    filter: Vec<u64>,
    filter_shift: u32,
}

impl<'a> Index<'a> {
    fn new(signature: &'a Signature) -> Self {
        let blocks = || (0..signature.weak.len()).rev();
        let bits = (signature.weak.len() as u64 * 64).next_power_of_two().clamp(64, 1 << 31);
        let filter_shift = 32 - bits.trailing_zeros();
        let mut filter = vec![0u64; bits as usize / 64];
        for w in &signature.weak {
            let bit = (w >> filter_shift) as usize;
            filter[bit / 64] |= 1 << (bit % 64);
        }
        Self {
            signature,
            by_strong: blocks().map(|i| (signature.strong[i], i)).collect(),
            by_weak: blocks().map(|i| (signature.weak[i], i)).collect(),
            filter,
            filter_shift,
        }
    }

    /// Whether block `i` exists and is at the start of `data`.
    fn is_at(&self, i: usize, data: &[u8]) -> bool {
        i < self.signature.strong.len()
            && data.get(..self.signature.block_len(i)).is_some_and(|d| strong_hash(d) == self.signature.strong[i])
    }

    /// Find blocks that begin in the first `len` bytes of `data`, which is at `start` in the file.
    fn search(&self, start: u64, data: &[u8], len: usize) -> Vec<Found> {
        let table = gear();
        let block = self.signature.block as usize;
        let mut found = Vec::new();
        let mut push = |at: usize, block: usize| found.push(Found { offset: start + at as u64, block });
        let mut pos = 0;
        let mut expected = Some((start / self.signature.block) as usize);
        // False alarms cost a strong hash each. Crafted or odd data must not make them add up.
        let mut false_alarms = len / block + 16;
        'blocks: while pos < len {
            if let Some(i) = expected.take() {
                if self.is_at(i, &data[pos..]) {
                    push(pos, i);
                    pos += self.signature.block_len(i);
                    expected = Some(i + 1);
                    continue;
                }
                // Data changed in place affects only this block.
                if pos + block < len && self.is_at(i + 1, &data[pos + block..]) {
                    push(pos + block, i + 1);
                    pos += block + self.signature.block_len(i + 1);
                    expected = Some(i + 2);
                    continue;
                }
            }
            let Some(first) = data.get(pos..pos + WINDOW) else { break };
            let mut h = first.iter().fold(0, |h, b| roll(h, *b, table));
            // The last position that turned out to be a false alarm, and its hash.
            let mut last_alarm = (usize::MAX, 0);
            loop {
                let w = (h >> 32) as u32;
                let bit = (w >> self.filter_shift) as usize;
                if self.filter[bit / 64] & (1 << (bit % 64)) != 0 && self.by_weak.contains_key(&w) {
                    if last_alarm == (pos.wrapping_sub(1), w) {
                        // A run of equal bytes that ends before the block would.
                        last_alarm.0 = pos;
                    } else if let Some(d) = data.get(pos..pos + block) {
                        if let Some(&i) = self.by_strong.get(&strong_hash(d)) {
                            push(pos, i);
                            pos += block;
                            expected = Some(i + 1);
                            continue 'blocks;
                        }
                        last_alarm = (pos, w);
                        false_alarms -= 1;
                        if false_alarms == 0 {
                            break 'blocks;
                        }
                    }
                }
                if pos + 1 >= len || pos + WINDOW >= data.len() {
                    break 'blocks;
                }
                h = roll(h, data[pos + WINDOW], table);
                pos += 1;
            }
        }
        found
    }
}

/// Search a local file for the blocks of `signature`. Also returns the file's hash.
fn search(file: &File, size: u64, signature: &Signature) -> Result<(Vec<Found>, Hash), TransferError> {
    let index = Index::new(signature);
    let mut all = Vec::new();
    let work = |start, data: &[u8]| index.search(start, data, (size - start).min(SEGMENT) as usize);
    let hash = for_segments(file, size, signature.block, work, |found| {
        all.extend(found);
        Ok(())
    })?;
    Ok((all, hash))
}

/// Join adjacent copies and determine what is missing. `None` if that is most of it. Copies must
/// be ordered by `dst` and not overlap.
fn assemble(ordered: impl Iterator<Item = Copy>, size: u64) -> Option<Delta> {
    let mut delta = Delta::default();
    let mut pos = 0;
    let mut reused = 0;
    let mut fill = |from: u64, to: u64| {
        let starts = (from..to).step_by(MIN_RANGE_SIZE as usize);
        delta.gaps.extend(starts.map(|s| FileRange::new(s, (s + MIN_RANGE_SIZE).min(to))));
    };
    for c in ordered {
        fill(pos, c.dst);
        pos = c.dst + c.len;
        reused += c.len;
        match delta.copies.last_mut() {
            Some(l) if l.dst + l.len == c.dst && l.src + l.len == c.src => l.len += c.len,
            _ => delta.copies.push(c),
        }
    }
    fill(pos, size);
    (reused >= size / MIN_GAIN).then_some(delta)
}

/// The local file is the new version and `signature` describes the old one.
pub(crate) fn plan_push(new: &File, size: u64, signature: &Signature) -> Result<(Option<Delta>, Hash), TransferError> {
    let (found, hash) = search(new, size, signature)?;
    let mut end = 0;
    let copies = found.iter().filter_map(|f| {
        // Matches of neighbouring segments may overlap.
        let skip = end.max(f.offset) - f.offset;
        let len = signature.block_len(f.block) as u64;
        (skip < len).then(|| {
            end = f.offset + len;
            Copy { dst: f.offset + skip, src: f.block as u64 * signature.block + skip, len: len - skip }
        })
    });
    Ok((assemble(copies, size), hash))
}

/// The local file is the old version and `signature` describes the new one.
pub(crate) fn plan_pull(old: &File, size: u64, signature: &Signature) -> Result<Option<Delta>, TransferError> {
    let (found, _) = search(old, size, signature)?;
    let have: HashMap<&Strong, u64> = found.iter().map(|f| (&signature.strong[f.block], f.offset)).collect();
    let copies = signature.strong.iter().enumerate().filter_map(|(i, strong)| {
        let src = *have.get(strong)?;
        Some(Copy { dst: i as u64 * signature.block, src, len: signature.block_len(i) as u64 })
    });
    Ok(assemble(copies, signature.size))
}

/// Copy between two versions of a file, in parallel. `copy` copies one piece.
pub(crate) fn copy_all(
    copies: &[Copy],
    copy: impl Fn(Copy) -> Result<(), TransferError> + Sync,
) -> Result<(), TransferError> {
    const PIECE: u64 = MIN_RANGE_SIZE;
    copies
        .par_iter()
        .flat_map(|c| {
            (0..c.len.div_ceil(PIECE)).into_par_iter().map(move |i| Copy {
                dst: c.dst + i * PIECE,
                src: c.src + i * PIECE,
                len: PIECE.min(c.len - i * PIECE),
            })
        })
        .try_for_each(&copy)
}

// ---- messages ----

/// Decode `COPY`. Destinations must ascend from `pos`, which caps the work at one pass over the
/// new file, however many messages there are.
pub(crate) fn decode_copies(
    payload: &[u8],
    pos: &mut u64,
    new_size: u64,
    old_size: u64,
) -> Result<Vec<Copy>, TransferError> {
    let mut d = Decoder(payload);
    let mut out = Vec::new();
    while !d.is_empty() {
        let c = Copy { dst: d.u64()?, src: d.u64()?, len: d.u64()? };
        let end = |start: u64, limit: u64| start.checked_add(c.len).filter(|&e| e <= limit);
        match (end(c.dst, new_size), end(c.src, old_size)) {
            (Some(e), Some(_)) if c.dst >= *pos && c.len > 0 => *pos = e,
            _ => return Err(proto("invalid copy")),
        }
        out.push(c);
    }
    Ok(out)
}

/// Client side of a push: have the server copy what it has. It does so in the background.
pub(crate) async fn request_copies(control: &mut BoxStream, copies: &[Copy]) -> Result<(), TransferError> {
    for part in copies.chunks(MAX_CONTROL_FRAME / COPY_ENTRY) {
        let msg = part.iter().fold(Encoder::default(), |e, c| e.u64(c.dst).u64(c.src).u64(c.len));
        write_frame(control, frame::COPY, &msg.0).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_io::{copy_at, write_all_at};

    fn noise(len: usize, seed: u8) -> Vec<u8> {
        let mut out = vec![0u8; len];
        blake3::Hasher::new().update(&[seed]).finalize_xof().fill(&mut out);
        out
    }

    fn file(data: &[u8]) -> File {
        let f = tempfile::tempfile().unwrap();
        write_all_at(&f, data, 0).unwrap();
        f
    }

    fn signature(f: &File, data: &[u8]) -> Signature {
        let mut s = Signature::new(data.len() as u64);
        let hash = sign(f, data.len() as u64, |p| s.add(&p)).unwrap();
        assert!(s.is_complete());
        assert_eq!(hash, *blake3::hash(data).as_bytes());
        s
    }

    /// Build `new` as transfers in both directions would. Returns the bytes that had to be sent.
    fn apply(old: &[u8], new: &[u8]) -> Option<usize> {
        let (old_file, new_file) = (file(old), file(new));
        let (push, hash) = plan_push(&new_file, new.len() as u64, &signature(&old_file, old)).unwrap();
        assert_eq!(hash, *blake3::hash(new).as_bytes());
        let pull = plan_pull(&old_file, old.len() as u64, &signature(&new_file, new)).unwrap();
        let sent = [push, pull].map(|delta| {
            let delta = delta?;
            let built = tempfile::tempfile().unwrap();
            let msg = delta.copies.iter().fold(Encoder::default(), |e, c| e.u64(c.dst).u64(c.src).u64(c.len));
            decode_copies(&msg.0, &mut 0, new.len() as u64, old.len() as u64).unwrap();
            copy_all(&delta.copies, |c| Ok(copy_at(&old_file, c.src, &built, c.dst, c.len)?)).unwrap();
            for g in &delta.gaps {
                write_all_at(&built, &new[g.start as usize..g.end as usize], g.start).unwrap();
            }
            let mut result = vec![0; new.len()];
            read_exact_at(&built, &mut result, 0).unwrap();
            assert!(result == new);
            Some(delta.gaps.iter().map(|g| g.size() as usize).sum())
        });
        assert_eq!(sent[0].is_some(), sent[1].is_some());
        sent[0].max(sent[1])
    }

    #[test]
    fn sends_little_for_small_changes() {
        const KIB: usize = 1024;
        let old = noise(40 * KIB * KIB + 1234, 1);
        let edit = |f: &dyn Fn(&mut Vec<u8>)| {
            let mut new = old.clone();
            f(&mut new);
            apply(&old, &new).unwrap()
        };
        assert_eq!(edit(&|_| {}), 0);
        assert!(edit(&|v| v[20_000_000] ^= 1) <= 64 * KIB);
        assert!(edit(&|v| v.extend(noise(1000, 2))) <= 65 * KIB);
        // Everything behind an insertion or deletion moves, also relative to the segments.
        for at in [0, 5, 4_194_303, 17_000_000] {
            assert!(edit(&|v| drop(v.splice(at..at, noise(1000, 2)))) <= 128 * KIB, "{at}");
            assert!(edit(&|v| drop(v.drain(at..at + 100_005))) <= 192 * KIB, "{at}");
        }
        assert!(edit(&|v| v.rotate_left(20_000_000)) <= 256 * KIB);
        assert!(edit(&|v| v.truncate(30_000_000)) <= 64 * KIB);
        // Many scattered changes.
        assert!(edit(&|v| v.iter_mut().step_by(1 << 20).for_each(|b| *b ^= 1)) <= 41 * 64 * KIB);
        assert!(apply(&old, &noise(40 * KIB * KIB, 2)).is_none());
    }

    #[test]
    fn copes_with_repetitive_data() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(apply(&vec![0; 10 * MIB], &vec![0; 30 * MIB]), Some(0));
        // Matches that extend into the next segment, which finds its own. A download has to fetch
        // the two blocks with noise, and the short one at the end.
        let new = [&noise(70_000, 3)[..], &vec![0; 10 * MIB]].concat();
        assert_eq!(apply(&vec![0; 10 * MIB], &new), Some(2 * 65_536 + 70_000 % 65_536));
        // Runs of zeroes of awkward lengths between data that moved.
        let (a, b) = (noise(5 * MIB, 1), noise(5 * MIB, 2));
        let old = [&a[..], &vec![0; 3 * MIB], &b].concat();
        let new = [&noise(77, 3)[..], &a, &vec![0; 2 * MIB + 12_345], &b].concat();
        assert!(apply(&old, &new).unwrap() <= 512 * 1024);
        // A pattern shorter than a block, shifted.
        let pattern: Vec<u8> = (0..20 * MIB).map(|i| (i % 251) as u8).collect();
        assert!(apply(&pattern, &pattern[100..]).unwrap() <= 128 * 1024);
    }

    #[test]
    fn copies_are_validated() {
        let msg = |c: &[(u64, u64, u64)]| c.iter().fold(Encoder::default(), |e, c| e.u64(c.0).u64(c.1).u64(c.2)).0;
        let check = |c: &[(u64, u64, u64)]| decode_copies(&msg(c), &mut 10, 100, 50).is_ok();
        assert!(check(&[(10, 0, 50), (60, 0, 40)]));
        for bad in [(0, 0, 10), (10, 1, 50), (60, 0, 41), (10, 0, 0), (10, u64::MAX, 2), (u64::MAX, 0, 2)] {
            assert!(!check(&[bad]), "{bad:?}");
        }
        assert!(!check(&[(10, 0, 10), (19, 0, 10)]), "overlap");
    }

    #[test]
    fn signatures_are_bounded() {
        let mut s = Signature::new(MIN_BLOCK * 2);
        assert!(s.add(&[0; SIGNATURE_ENTRY - 1]).is_err());
        assert!(s.add(&[0; SIGNATURE_ENTRY * 3]).is_err());
    }
}
