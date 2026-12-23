//! Client session: one authenticated control stream, reused for any number of files.

use crate::error::TransferError;
use crate::integrity::Hash;
use crate::paths::MAX_PATH_LEN;
use crate::resume::SourceId;
use crate::transfer::framing::{
    frame, proto, read_reply, write_frame, BoxStream, Decoder, Encoder, Role, MAX_CONTROL_FRAME,
};
use crate::transport::{ConnectOptions, Connector};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct TransferOptions {
    /// Fixed number of data streams; `None` picks and adapts automatically.
    pub streams: Option<usize>,
    pub chunk_size: Option<usize>,
    pub compress: bool,
    /// Send changed files in full instead of only what differs from the version at the
    /// destination.
    pub whole_files: bool,
    pub show_progress: bool,
}

/// A file offered in a manifest.
#[derive(Debug, Clone)]
pub struct ManifestEntry {
    /// Path relative to the server's directory.
    pub path: String,
    pub size: u64,
    pub hash: Hash,
}

/// One entry of a remote directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    /// Relative to the listed directory, `/`-separated. Empty if the listed path is itself a file.
    /// Chosen by the server: resolve it with [`crate::paths::resolve_under_root`] before use.
    pub path: String,
    pub is_dir: bool,
    pub size: u64,
    /// In nanoseconds since 1970, 0 if unknown.
    pub mtime_ns: i64,
}

#[derive(Debug, Default)]
pub struct Listing {
    pub entries: Vec<ListEntry>,
    /// Symlinks, unreadable directories, and names that cannot be transferred.
    pub skipped: u64,
}

/// What can be said about a file at the destination without reading it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuickCheck {
    /// Absent, or of a different size.
    Needed = 0,
    /// Same size and modification time.
    UpToDate = 1,
    /// Same size, but another modification time. The content has to be compared.
    Unclear = 2,
}

impl From<u8> for QuickCheck {
    fn from(b: u8) -> Self {
        match b {
            1 => Self::UpToDate,
            2 => Self::Unclear,
            _ => Self::Needed,
        }
    }
}

impl QuickCheck {
    /// Compare a source with what is at its destination.
    pub fn new(source: SourceId, dest: &std::path::Path) -> Self {
        match std::fs::metadata(dest) {
            Ok(m) if m.is_file() && m.len() == source.size => {
                if source.mtime_ns != 0 && SourceId::of(&m) == source {
                    Self::UpToDate
                } else {
                    Self::Unclear
                }
            }
            _ => Self::Needed,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PullOptions {
    /// Skip the transfer if the local file is up to date, see [`crate::PushOptions`].
    pub skip_unchanged: bool,
    pub always_compare_content: bool,
}

pub struct Client {
    pub(crate) connector: Arc<Connector>,
    pub(crate) opts: TransferOptions,
    pub(crate) rtt: Duration,
    /// `None` after an error left the stream in an unknown state; reopened on demand.
    control: Option<BoxStream>,
}

impl Client {
    pub async fn connect(
        host: &str,
        port: u16,
        connect: &ConnectOptions,
        opts: TransferOptions,
    ) -> Result<Self, TransferError> {
        let connector = Arc::new(Connector::new(host, port, connect).await?);
        let (control, rtt) = connector.open(Role::Control).await?;
        Ok(Self { connector, opts, rtt, control: Some(control) })
    }

    pub fn transport_name(&self) -> &'static str {
        self.connector.transport_name()
    }

    /// Another session to the same server, connected on first use.
    pub(crate) fn sibling(&self) -> Self {
        let opts = TransferOptions { show_progress: false, ..self.opts.clone() };
        Self { connector: self.connector.clone(), opts, rtt: self.rtt, control: None }
    }

    /// List a directory of the server, or a single file. Symlinks are left out.
    pub async fn list(&mut self, path: &str, recursive: bool) -> Result<Listing, TransferError> {
        if path.len() > MAX_PATH_LEN {
            return Err(TransferError::PathDenied("path too long".into()));
        }
        let mut control = self.acquire().await?;
        write_frame(&mut control, frame::LIST, &Encoder::default().str(path).u8(recursive as u8).0).await?;
        let mut out = Listing::default();
        loop {
            match read_reply(&mut control).await {
                Ok((frame::LIST_ENTRIES, p)) => {
                    let mut d = Decoder(&p);
                    while !d.is_empty() {
                        out.entries.push(ListEntry {
                            path: d.str()?.to_string(),
                            is_dir: d.u8()? == 1,
                            size: d.u64()?,
                            mtime_ns: d.u64()? as i64,
                        });
                    }
                }
                Ok((frame::LIST_END, p)) => {
                    out.skipped = Decoder(&p).u64()?;
                    self.release(control);
                    return Ok(out);
                }
                Ok(_) => return Err(proto("unexpected reply to LIST")),
                Err(e @ TransferError::RemoteError(_)) => {
                    self.release(control);
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Take the control stream. Callers give it back with [`release`](Self::release) only when the
    /// protocol is in a known state, so an error or cancellation can never desynchronise it.
    pub(crate) async fn acquire(&mut self) -> Result<BoxStream, TransferError> {
        match self.control.take() {
            Some(s) => Ok(s),
            None => {
                let (s, rtt) = self.connector.open(Role::Control).await?;
                self.rtt = rtt;
                Ok(s)
            }
        }
    }

    pub(crate) fn release(&mut self, control: BoxStream) {
        self.control = Some(control);
    }

    /// Ask which files the server already has, judging by size and modification time only.
    pub async fn quick_check(&mut self, files: &[(&str, SourceId)]) -> Result<Vec<QuickCheck>, TransferError> {
        let mut control = self.acquire().await?;
        let mut out = Vec::with_capacity(files.len());
        let mut rest = files;
        while !rest.is_empty() {
            let mut msg = Encoder::default();
            let mut n = 0;
            for (path, id) in rest {
                if msg.0.len() + 2 + path.len() + 16 > MAX_CONTROL_FRAME {
                    break;
                }
                msg = msg.str(path).u64(id.size).u64(id.mtime_ns as u64);
                n += 1;
            }
            if n == 0 {
                return Err(proto("path too long"));
            }
            write_frame(&mut control, frame::QUICK_CHECK, &msg.0).await?;
            match read_reply(&mut control).await? {
                (frame::QUICK_CHECK_RESULT, r) if r.len() == n => out.extend(r.iter().map(|&b| QuickCheck::from(b))),
                _ => return Err(proto("bad reply to a quick check")),
            }
            rest = &rest[n..];
        }
        self.release(control);
        Ok(out)
    }

    /// Ask which files the server already has. Returns one flag per entry, true = up to date.
    pub async fn check_manifest(&mut self, entries: &[ManifestEntry]) -> Result<Vec<bool>, TransferError> {
        let mut control = self.acquire().await?;
        let mut have = Vec::with_capacity(entries.len());
        let mut rest = entries;
        while !rest.is_empty() {
            let mut msg = Encoder::default();
            let mut n = 0;
            for e in rest {
                if msg.0.len() + 2 + e.path.len() + 40 > MAX_CONTROL_FRAME {
                    break;
                }
                msg = msg.str(&e.path).u64(e.size).raw(&e.hash);
                n += 1;
            }
            if n == 0 {
                return Err(proto("path too long"));
            }
            write_frame(&mut control, frame::MANIFEST, &msg.0).await?;
            match read_reply(&mut control).await? {
                (frame::MANIFEST_RESULT, flags) if flags.len() == n => have.extend(flags.iter().map(|&f| f == 1)),
                _ => return Err(proto("bad manifest reply")),
            }
            rest = &rest[n..];
        }
        self.release(control);
        Ok(have)
    }

    /// End the session cleanly.
    pub fn close(self) {
        drop(self.control);
    }
}
