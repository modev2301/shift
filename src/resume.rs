//! Checkpoints for interrupted transfers.
//!
//! A small SQLite database next to the local file records which ranges were transferred and their
//! hashes. It is only a hint: recorded ranges are always verified against the receiver's actual
//! bytes before being skipped, and the whole-file hash is checked at the end regardless.

use crate::base::FileRange;
use crate::error::TransferError;
use crate::integrity::Hash;
use crate::paths::append_suffix;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const CHECKPOINT_SUFFIX: &str = ".shift_checkpoint";

const SCHEMA: &str = "
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS source (id INTEGER PRIMARY KEY CHECK (id = 0), size INTEGER NOT NULL, mtime INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ranges (start INTEGER PRIMARY KEY, end INTEGER NOT NULL, hash BLOB NOT NULL);
";

fn db(e: rusqlite::Error) -> TransferError {
    TransferError::Io(std::io::Error::other(e))
}

/// Identifies one version of the source file. A changed source invalidates the checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceId {
    pub size: u64,
    pub mtime_ns: i64,
}

impl SourceId {
    pub fn of(meta: &std::fs::Metadata) -> Self {
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos() as i64);
        Self { size: meta.len(), mtime_ns }
    }
}

pub struct Checkpoint {
    path: PathBuf,
    conn: Connection,
    ranges: BTreeMap<u64, (u64, Hash)>,
}

/// `foo.tar` -> `foo.tar.shift_checkpoint`. Appended, so `foo.tar` and `foo.bin` do not collide.
pub fn checkpoint_path(file: &Path) -> PathBuf {
    append_suffix(file, CHECKPOINT_SUFFIX)
}

impl Checkpoint {
    /// Open the checkpoint for `file`, discarding recorded ranges if the source changed.
    pub fn open(file: &Path, source: SourceId) -> Result<Self, TransferError> {
        let path = checkpoint_path(file);
        let mut conn = Connection::open(&path).map_err(db)?;
        conn.execute_batch(SCHEMA).map_err(db)?;
        let want = (source.size as i64, source.mtime_ns);
        let have = conn
            .query_row("SELECT size, mtime FROM source", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
            .optional()
            .map_err(db)?;
        if have != Some(want) {
            let tx = conn.transaction().map_err(db)?;
            tx.execute("DELETE FROM ranges", []).map_err(db)?;
            tx.execute("INSERT OR REPLACE INTO source VALUES (0, ?1, ?2)", params![want.0, want.1]).map_err(db)?;
            tx.commit().map_err(db)?;
        }
        let ranges = {
            let mut stmt = conn.prepare("SELECT start, end, hash FROM ranges").map_err(db)?;
            let rows = stmt
                .query_map([], |r| Ok((r.get::<_, i64>(0)? as u64, (r.get::<_, i64>(1)? as u64, r.get::<_, Hash>(2)?))))
                .map_err(db)?;
            rows.collect::<Result<_, _>>().map_err(db)?
        };
        Ok(Self { path, conn, ranges })
    }

    pub fn record(&mut self, range: FileRange, hash: Hash) -> Result<(), TransferError> {
        self.conn
            .prepare_cached("INSERT OR REPLACE INTO ranges VALUES (?1, ?2, ?3)")
            .and_then(|mut s| s.execute(params![range.start as i64, range.end as i64, hash]))
            .map_err(db)?;
        self.ranges.insert(range.start, (range.end, hash));
        Ok(())
    }

    /// Forget ranges that failed verification.
    pub fn forget(&mut self, ranges: &[FileRange]) -> Result<(), TransferError> {
        let tx = self.conn.transaction().map_err(db)?;
        for r in ranges {
            tx.execute("DELETE FROM ranges WHERE start = ?1", [r.start as i64]).map_err(db)?;
            self.ranges.remove(&r.start);
        }
        tx.commit().map_err(db)
    }

    /// Recorded ranges that belong to `plan`, in file order.
    pub fn completed(&self, plan: &[FileRange]) -> Vec<(FileRange, Hash)> {
        plan.iter()
            .filter_map(|r| self.ranges.get(&r.start).filter(|(end, _)| *end == r.end).map(|(_, h)| (*r, *h)))
            .collect()
    }

    pub fn delete(self) -> Result<(), TransferError> {
        self.conn.close().map_err(|(_, e)| db(e))?;
        remove_files(&self.path)
    }
}

/// Remove the checkpoint for `file`, including SQLite sidecar files.
pub fn delete_checkpoint(file: &Path) -> Result<(), TransferError> {
    remove_files(&checkpoint_path(file))
}

fn remove_files(path: &Path) -> Result<(), TransferError> {
    for suffix in ["", "-wal", "-shm"] {
        match std::fs::remove_file(append_suffix(path, suffix)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    Ok(())
}

/// Whether `path` is one of shift's own working files, which recursive pushes skip.
pub fn is_working_file(path: &Path) -> bool {
    let name = path.file_name().map(|n| n.to_string_lossy()).unwrap_or_default();
    let base = name.strip_suffix("-wal").or_else(|| name.strip_suffix("-shm")).unwrap_or(&name);
    base.ends_with(CHECKPOINT_SUFFIX) || name.ends_with(crate::paths::PART_SUFFIX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SRC: SourceId = SourceId { size: 300, mtime_ns: 5 };

    #[test]
    fn persists_and_invalidates() {
        let d = tempfile::tempdir().unwrap();
        let f = d.path().join("foo.tar");
        let plan = [FileRange::new(0, 100), FileRange::new(100, 200), FileRange::new(200, 300)];
        {
            let mut c = Checkpoint::open(&f, SRC).unwrap();
            c.record(plan[0], [1; 32]).unwrap();
            c.record(plan[2], [3; 32]).unwrap();
        }
        let mut c = Checkpoint::open(&f, SRC).unwrap();
        assert_eq!(c.completed(&plan), [(plan[0], [1; 32]), (plan[2], [3; 32])]);
        assert!(c.completed(&[FileRange::new(0, 50)]).is_empty(), "boundaries must match");
        c.forget(&[plan[0]]).unwrap();
        drop(c);
        assert_eq!(Checkpoint::open(&f, SRC).unwrap().completed(&plan).len(), 1);
        let changed = SourceId { mtime_ns: 6, ..SRC };
        assert!(Checkpoint::open(&f, changed).unwrap().completed(&plan).is_empty());
    }

    #[test]
    fn delete_removes_sidecars() {
        let d = tempfile::tempdir().unwrap();
        let f = d.path().join("foo");
        let mut c = Checkpoint::open(&f, SRC).unwrap();
        c.record(FileRange::new(0, 1), [0; 32]).unwrap();
        c.delete().unwrap();
        assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 0);
        for s in ["", "-wal", "-shm"] {
            std::fs::write(append_suffix(&checkpoint_path(&f), s), b"x").unwrap();
        }
        delete_checkpoint(&f).unwrap();
        assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 0);
    }

    #[test]
    fn names() {
        assert_ne!(checkpoint_path(Path::new("foo.tar")), checkpoint_path(Path::new("foo.bin")));
        assert!(is_working_file(Path::new("a/foo.tar.shift_checkpoint-wal")));
        assert!(is_working_file(Path::new("foo.shift.part")));
        assert!(!is_working_file(Path::new("foo-wal")));
    }
}
