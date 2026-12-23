//! Types shared by both ends of a transfer.

use serde::Serialize;
use std::collections::VecDeque;
use std::sync::Mutex;

const MIB: u64 = 1024 * 1024;
/// Smallest unit of scheduling and resume.
pub const MIN_RANGE_SIZE: u64 = 8 * MIB;
/// Upper bound on ranges per file, so range lists always fit in one control frame.
pub const MAX_RANGES: usize = 4096;

/// Half-open byte range of a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileRange {
    pub start: u64,
    pub end: u64,
}

impl FileRange {
    pub fn new(start: u64, end: u64) -> Self {
        Self { start, end }
    }
    pub fn size(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }
}

/// Split a file into non-empty ranges.
///
/// Depends only on the file size, never on the stream count, so a transfer can be resumed with a
/// different number of streams.
pub fn plan_ranges(file_size: u64) -> Vec<FileRange> {
    // A power of two, so that ranges are subtrees of the file's hash (see `integrity`).
    let step = MIN_RANGE_SIZE.max(file_size.div_ceil(MAX_RANGES as u64).next_power_of_two());
    (0..file_size.div_ceil(step)).map(|i| FileRange::new(i * step, ((i + 1) * step).min(file_size))).collect()
}

/// Ranges waiting to be transferred.
pub struct RangeQueue(Mutex<VecDeque<FileRange>>);

impl RangeQueue {
    pub fn new(ranges: impl IntoIterator<Item = FileRange>) -> Self {
        Self(Mutex::new(ranges.into_iter().collect()))
    }
    pub fn pop(&self) -> Option<FileRange> {
        self.0.lock().unwrap().pop_front()
    }
    pub fn requeue(&self, ranges: impl IntoIterator<Item = FileRange>) {
        let mut q = self.0.lock().unwrap();
        ranges.into_iter().for_each(|r| q.push_front(r));
    }
    pub fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferStatus {
    #[default]
    Completed,
    /// The receiver already had identical content.
    Skipped,
    Failed,
}

/// Per-file result, printed by `--stats` / `--json`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct TransferReport {
    pub file: String,
    pub status: TransferStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Bytes of file content sent in this run (0 when skipped; excludes resumed ranges).
    pub bytes: u64,
    /// Bytes taken from an older version of the file at the destination.
    pub bytes_reused: u64,
    pub file_size: u64,
    pub duration_ms: u64,
    /// MiB per second over `bytes`.
    pub throughput_mib_s: f64,
    pub streams_initial: usize,
    pub streams_peak: usize,
    /// Data streams that failed or stalled and were replaced.
    pub stream_failures: usize,
    pub rtt_ms: f64,
    pub ranges_total: usize,
    pub ranges_resumed: usize,
    pub transport: &'static str,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_cover_file_without_gaps_or_empties() {
        for size in [0, 1, 3, MIN_RANGE_SIZE - 1, MIN_RANGE_SIZE, MIN_RANGE_SIZE + 1, 5 << 30, 10 << 40, (10 << 40) + 1]
        {
            let r = plan_ranges(size);
            assert!(r.len() <= MAX_RANGES);
            assert!(r.len() < 2 || r[0].size().is_power_of_two());
            assert!(r.iter().all(|r| r.size() > 0));
            let mut pos = 0;
            for x in &r {
                assert_eq!(x.start, pos);
                pos = x.end;
            }
            assert_eq!(pos, size);
        }
    }

    #[test]
    fn queue_requeues_in_front() {
        let q = RangeQueue::new(plan_ranges(3 * MIN_RANGE_SIZE));
        let first = q.pop().unwrap();
        q.requeue([first]);
        assert_eq!(q.pop(), Some(first));
        assert_eq!(q.len(), 2);
    }
}
