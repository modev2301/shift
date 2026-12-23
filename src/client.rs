//! Client session: one authenticated control stream, reused for any number of files.

use crate::error::TransferError;
use crate::integrity::Hash;
use crate::transfer::framing::{frame, proto, read_reply, write_frame, BoxStream, Encoder, Role, MAX_CONTROL_FRAME};
use crate::transport::{ConnectOptions, Connector};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct TransferOptions {
    /// Fixed number of data streams; `None` picks and adapts automatically.
    pub streams: Option<usize>,
    pub chunk_size: Option<usize>,
    pub compress: bool,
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

    pub async fn transport_name(&self) -> &'static str {
        self.connector.transport_name().await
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
    pub async fn close(mut self) {
        self.control = None;
        self.connector.close().await;
    }
}
