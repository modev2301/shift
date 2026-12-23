//! Sending only what changed, when the receiver has an older version of a file.
//!
//! Both versions are cut into chunks at positions that depend on their content, so an insertion
//! moves the boundaries along with the data. Chunks the receiver already has, wherever they are,
//! are copied locally; the rest is transferred as ordinary ranges. The result is verified by the
//! hash of the whole file like every transfer, so none of this is trusted for correctness.

use super::framing::{frame, proto, read_reply, write_frame, BoxStream, Decoder, Encoder, MAX_CONTROL_FRAME};
use crate::base::{FileRange, MIN_RANGE_SIZE};
use crate::error::TransferError;
use crate::file_io::{blocking, read_exact_at};
use crate::integrity::Hash;
use rayon::prelude::*;
use std::collections::HashMap;
use std::fs::File;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Below this, comparing costs more than sending.
const MIN_SIZE: u64 = 1024 * 1024;
/// Round-trip time from which a link is assumed to be slower than reading and hashing the file.
const MIN_RTT: Duration = Duration::from_millis(2);
/// Use the old version only if it provides at least 1/8 of the new one.
const MIN_GAIN: u64 = 8;

const MIN_AVERAGE: u64 = 64 * 1024;
const MAX_AVERAGE: u64 = 1024 * 1024;
/// Bounds the size of a signature, and so the files for which this is available (4 TiB).
const MAX_CHUNKS: u64 = 4 * 1024 * 1024;
/// Segments processed at once. Each is held in memory.
const PARALLEL_SEGMENTS: usize = 4;
/// Upper bound on separate ranges to transfer.
const MAX_GAPS: usize = 256;

const SIGNATURE_ENTRY: usize = 4 + 32;
const COPY_ENTRY: usize = 3 * 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Chunk {
    pub start: u64,
    pub len: u32,
    pub hash: Hash,
}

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

pub fn is_worth_trying(wanted: Option<bool>, rtt: Duration, new_size: u64, old_size: u64) -> bool {
    wanted.unwrap_or(rtt >= MIN_RTT)
        && new_size >= MIN_SIZE
        && old_size >= MIN_SIZE
        && new_size.max(old_size) / MAX_AVERAGE <= MAX_CHUNKS
}

fn average_for(size: u64) -> u64 {
    (size / 32768).next_power_of_two().clamp(MIN_AVERAGE, MAX_AVERAGE)
}

// ---- chunking ----

fn gear() -> &'static [u64; 256] {
    static TABLE: OnceLock<[u64; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut bytes = [0u8; 2048];
        blake3::Hasher::new().update(b"shift gear table").finalize_xof().fill(&mut bytes);
        std::array::from_fn(|i| u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes")))
    })
}

/// Length of the first chunk of `data`: ends where a rolling hash of the last 64 bytes hits a
/// pattern, which happens every `average` bytes or so.
fn cut(data: &[u8], average: usize) -> usize {
    let (min, max) = (average / 4, (average * 4).min(data.len()));
    if data.len() <= min {
        return data.len();
    }
    let table = gear();
    let mask = !(u64::MAX >> average.trailing_zeros());
    let mut h = 0u64;
    for (i, b) in data[..max].iter().enumerate().skip(min - 64) {
        h = (h << 1).wrapping_add(table[*b as usize]);
        if i >= min && h & mask == 0 {
            return i + 1;
        }
    }
    max
}

/// Split a file into chunks. Works on segments in parallel; chunk boundaries fall back into step
/// shortly after each segment's start.
pub fn chunk_file(file: &File, size: u64, average: u64) -> Result<Vec<Chunk>, TransferError> {
    let segment = (16 * 1024 * 1024).max(average * 32);
    let starts: Vec<u64> = (0..size.div_ceil(segment)).map(|i| i * segment).collect();
    let mut out = Vec::new();
    // Reused, because faulting in new memory takes longer than hashing.
    let mut buffers = vec![Vec::new(); PARALLEL_SEGMENTS];
    for group in starts.chunks(PARALLEL_SEGMENTS) {
        let parts: Vec<Vec<Chunk>> = group
            .par_iter()
            .zip(buffers.par_iter_mut())
            .map(|(&start, buf): (_, &mut Vec<u8>)| {
                buf.resize(segment.min(size - start) as usize, 0);
                read_exact_at(file, buf, start)?;
                let mut chunks = Vec::new();
                let mut pos = 0;
                while pos < buf.len() {
                    let len = cut(&buf[pos..], average as usize);
                    let hash = *blake3::hash(&buf[pos..pos + len]).as_bytes();
                    chunks.push(Chunk { start: start + pos as u64, len: len as u32, hash });
                    pos += len;
                }
                Ok(chunks)
            })
            .collect::<Result<_, TransferError>>()?;
        out.extend(parts.into_iter().flatten());
    }
    Ok(out)
}

// ---- planning ----

/// Work out how to build `new` from `old`. `None` if there is too little in common.
pub fn plan(new: &[Chunk], old: &[Chunk]) -> Option<Delta> {
    let size: u64 = new.iter().map(|c| c.len as u64).sum();
    let known: HashMap<&Hash, &Chunk> = old.iter().rev().map(|c| (&c.hash, c)).collect();
    let mut source: Vec<Option<u64>> =
        new.iter().map(|c| known.get(&c.hash).filter(|o| o.len == c.len).map(|o| o.start)).collect();

    // Every gap costs overhead, so send short matches between gaps rather than have too many.
    let mut shortest = MIN_AVERAGE;
    loop {
        let mut gaps = 0;
        let mut i = 0;
        while i < new.len() {
            let have = source[i].is_some();
            let end = (i..new.len()).find(|&j| source[j].is_some() != have).unwrap_or(new.len());
            let bytes: u64 = new[i..end].iter().map(|c| c.len as u64).sum();
            if !have {
                gaps += 1;
            } else if i > 0 && end < new.len() && bytes < shortest {
                source[i..end].fill(None);
            }
            i = end;
        }
        if gaps <= MAX_GAPS {
            break;
        }
        shortest *= 2;
    }

    let mut delta = Delta::default();
    let mut reused = 0;
    for (c, src) in new.iter().zip(source) {
        let len = c.len as u64;
        match src {
            Some(src) => {
                reused += len;
                match delta.copies.last_mut() {
                    Some(l) if l.dst + l.len == c.start && l.src + l.len == src => l.len += len,
                    _ => delta.copies.push(Copy { dst: c.start, src, len }),
                }
            }
            None => match delta.gaps.last_mut() {
                Some(g) if g.end == c.start && g.size() + len <= MIN_RANGE_SIZE => g.end += len,
                _ => delta.gaps.push(FileRange::new(c.start, c.start + len)),
            },
        }
    }
    (reused >= size / MIN_GAIN).then_some(delta)
}

/// Copy between two versions of a file, in parallel. `write` stores data at an offset of the new
/// one.
pub fn copy_ranges(
    old: &File,
    copies: &[Copy],
    write: impl Fn(&[u8], u64) -> Result<(), TransferError> + Sync,
) -> Result<(), TransferError> {
    const PIECE: usize = 1024 * 1024;
    copies
        .par_iter()
        .flat_map(|c| (0..c.len.div_ceil(PIECE as u64)).into_par_iter().map(move |i| (c, i * PIECE as u64)))
        .try_for_each_init(Vec::new, |buf, (c, done)| {
            buf.resize((c.len - done).min(PIECE as u64) as usize, 0);
            read_exact_at(old, buf, c.src + done)?;
            write(buf, c.dst + done)
        })
}

// ---- messages ----

pub(crate) fn encode_signature(chunks: &[Chunk]) -> impl Iterator<Item = Vec<u8>> + '_ {
    chunks
        .chunks(MAX_CONTROL_FRAME / SIGNATURE_ENTRY)
        .map(|part| part.iter().fold(Encoder::default(), |e, c| e.raw(&c.len.to_le_bytes()).raw(&c.hash)).0)
}

/// Decode the payload of `SIGN`: the average chunk size to use.
pub(crate) fn decode_sign(payload: &[u8], size: u64) -> Result<u64, TransferError> {
    let mut d = Decoder(payload);
    let average = d.u64()?;
    d.finish()?;
    if !average.is_power_of_two() || !(MIN_AVERAGE..=MAX_AVERAGE).contains(&average) || size / average > MAX_CHUNKS {
        return Err(proto("invalid chunk size"));
    }
    Ok(average)
}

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

/// Which side has the new version.
#[derive(Clone, std::marker::Copy, PartialEq, Eq)]
pub(crate) enum NewIs {
    Local,
    Remote,
}

/// Client side: compare the local file with the server's, on a control stream that is in a push
/// or pull.
pub(crate) async fn compare(
    control: &mut BoxStream,
    local: Arc<File>,
    local_size: u64,
    remote_size: u64,
    new_is: NewIs,
) -> Result<Option<Delta>, TransferError> {
    let average = average_for(local_size.max(remote_size));
    write_frame(control, frame::SIGN, &average.to_le_bytes()).await?;
    let ours = tokio::spawn(blocking(move || chunk_file(&local, local_size, average)));
    let mut theirs = Vec::new();
    let mut pos = 0u64;
    loop {
        match read_reply(control).await? {
            (frame::SIGNATURE, p) => {
                let mut d = Decoder(&p);
                while !d.is_empty() {
                    let len = u32::from_le_bytes(d.array()?);
                    if len == 0 || pos + len as u64 > remote_size {
                        return Err(proto("invalid signature"));
                    }
                    theirs.push(Chunk { start: pos, len, hash: d.array()? });
                    pos += len as u64;
                }
            }
            (frame::SIGNATURE_END, _) if pos == remote_size => break,
            _ => return Err(proto("unexpected reply to SIGN")),
        }
    }
    let ours = ours.await.map_err(|e| TransferError::Io(std::io::Error::other(e)))??;
    blocking(move || Ok(if new_is == NewIs::Local { plan(&ours, &theirs) } else { plan(&theirs, &ours) })).await
}

/// Client side of a push: have the server copy what it has.
pub(crate) async fn request_copies(control: &mut BoxStream, copies: &[Copy]) -> Result<(), TransferError> {
    for part in copies.chunks(MAX_CONTROL_FRAME / COPY_ENTRY) {
        let msg = part.iter().fold(Encoder::default(), |e, c| e.u64(c.dst).u64(c.src).u64(c.len));
        write_frame(control, frame::COPY, &msg.0).await?;
        if read_reply(control).await?.0 != frame::COPY_OK {
            return Err(proto("unexpected reply to COPY"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noise(len: usize, seed: u8) -> Vec<u8> {
        let mut out = vec![0u8; len];
        blake3::Hasher::new().update(&[seed]).finalize_xof().fill(&mut out);
        out
    }

    fn chunks(data: &[u8]) -> (File, Vec<Chunk>) {
        let f = tempfile::tempfile().unwrap();
        crate::file_io::write_all_at(&f, data, 0).unwrap();
        let c = chunk_file(&f, data.len() as u64, MIN_AVERAGE).unwrap();
        (f, c)
    }

    /// Build `new` as a transfer would, and return the number of bytes that had to be sent.
    fn apply(old: &[u8], new: &[u8]) -> Option<usize> {
        let ((f, old_chunks), (_, new_chunks)) = (chunks(old), chunks(new));
        let delta = plan(&new_chunks, &old_chunks)?;
        assert!(delta.gaps.len() <= MAX_GAPS + new.len() / MIN_RANGE_SIZE as usize);
        let built = std::sync::Mutex::new(vec![0u8; new.len()]);
        let write = |d: &[u8], o: u64| {
            built.lock().unwrap()[o as usize..][..d.len()].copy_from_slice(d);
            Ok(())
        };
        copy_ranges(&f, &delta.copies, write).unwrap();
        let mut sent = 0;
        for g in &delta.gaps {
            let r = g.start as usize..g.end as usize;
            write(&new[r.clone()], g.start).unwrap();
            sent += r.len();
        }
        assert!(built.into_inner().unwrap() == new);
        Some(sent)
    }

    #[test]
    fn chunks_cover_the_file() {
        for data in [noise(40 << 20, 1), vec![0; 20 << 20], noise(1, 1), vec![]] {
            let (_, c) = chunks(&data);
            let mut pos = 0;
            for c in &c {
                assert_eq!(c.start, pos);
                assert!(c.len > 0 && c.len as u64 <= 4 * MIN_AVERAGE);
                pos += c.len as u64;
            }
            assert_eq!(pos, data.len() as u64);
        }
        let average = (40 << 20) / chunks(&noise(40 << 20, 1)).1.len();
        assert!((48 << 10..120 << 10).contains(&average), "{average}");
    }

    #[test]
    fn sends_little_for_small_changes() {
        let old = noise(40 << 20, 1);
        let edit = |f: &dyn Fn(&mut Vec<u8>)| {
            let mut new = old.clone();
            f(&mut new);
            apply(&old, &new).unwrap()
        };
        assert_eq!(edit(&|_| {}), 0);
        assert!(edit(&|v| v[20 << 20] ^= 1) <= 512 << 10);
        assert!(edit(&|v| v.extend(noise(1000, 2))) <= 512 << 10);
        // Everything behind an insertion or deletion moves, also relative to the segments.
        assert!(edit(&|v| drop(v.splice(5..5, noise(1000, 2)))) <= 1536 << 10);
        assert!(edit(&|v| drop(v.drain(5..100_005))) <= 1536 << 10);
        // Halves swapped.
        assert!(edit(&|v| v.rotate_left(20 << 20)) <= 1536 << 10);
        // Far more scattered changes than ranges allowed.
        edit(&|v| v.iter_mut().step_by(140_000).for_each(|b| *b ^= 1));
    }

    #[test]
    fn gives_up_on_unrelated_files() {
        assert_eq!(apply(&noise(10 << 20, 1), &noise(10 << 20, 2)), None);
        // Repetitive content, where many chunks are alike.
        assert_eq!(apply(&vec![0; 10 << 20], &vec![0; 30 << 20]), Some(0));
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
        assert!(decode_sign(&65536u64.to_le_bytes(), 1).is_ok());
        for bad in [0u64, 1, 65537, 2 << 20] {
            assert!(decode_sign(&bad.to_le_bytes(), 1).is_err());
        }
    }
}
