#![allow(dead_code)] // each test binary uses a different part

use shift::{Client, ConnectOptions, Server, ServerOptions, ServerTrust, TransferOptions};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub const TOKEN: &str = "an-integration-test-token";
pub const MIB: usize = 1024 * 1024;

/// Deterministic incompressible data.
pub fn noise(len: usize, seed: u8) -> Vec<u8> {
    let mut out = vec![0u8; len];
    blake3::Hasher::new().update(&[seed]).finalize_xof().fill(&mut out);
    out
}

pub struct TestServer {
    pub dir: TempDir,
    pub port: u16,
    pub fingerprint: Option<[u8; 32]>,
    task: JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TestServer {
    pub fn start(configure: impl FnOnce(&mut ServerOptions)) -> Self {
        Self::start_in(tempfile::tempdir().unwrap(), configure)
    }

    pub fn start_in(dir: TempDir, configure: impl FnOnce(&mut ServerOptions)) -> Self {
        let mut opts = ServerOptions::new(dir.path().join("root"), TOKEN, dir.path().join("state"));
        opts.listen = "127.0.0.1:0".parse().unwrap();
        opts.max_sessions_per_ip = 100;
        opts.allow_plaintext = true;
        configure(&mut opts);
        let server = Server::bind(opts).unwrap();
        let (port, fingerprint) = (server.local_addr().unwrap().port(), server.fingerprint());
        let task = tokio::spawn(server.run());
        Self { dir, port, fingerprint, task }
    }

    /// Stop the server, keeping its directory.
    pub async fn stop(mut self) -> TempDir {
        self.task.abort();
        let _ = (&mut self.task).await;
        std::mem::replace(&mut self.dir, tempfile::tempdir().unwrap())
    }

    pub fn root(&self) -> PathBuf {
        self.dir.path().join("root")
    }

    pub async fn client(&self) -> Client {
        client(self.port, None, TransferOptions::default()).await.unwrap()
    }
}

pub fn connect_options(trust: Option<ServerTrust>) -> ConnectOptions {
    ConnectOptions { token: Some(TOKEN.into()), trust, ..Default::default() }
}

pub async fn client(
    port: u16,
    trust: Option<ServerTrust>,
    opts: TransferOptions,
) -> Result<Client, shift::TransferError> {
    Client::connect("127.0.0.1", port, &connect_options(trust), opts).await
}

pub fn write(dir: &Path, name: &str, data: &[u8]) -> PathBuf {
    let p = dir.join(name);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, data).unwrap();
    p
}

/// Everything below `dir`, to check that nothing unexpected was created.
pub fn listing(dir: &Path) -> Vec<String> {
    let mut v: Vec<_> = walkdir::WalkDir::new(dir)
        .min_depth(1)
        .into_iter()
        .map(|e| e.unwrap().path().strip_prefix(dir).unwrap().display().to_string())
        .collect();
    v.sort();
    v
}

/// TCP proxy that forwards `budget` client bytes and then cuts connections.
pub struct Proxy {
    pub port: u16,
    pub cut: CancellationToken,
}

#[derive(Clone, Copy, PartialEq)]
pub enum After {
    /// Drop every connection and refuse new ones.
    Dead,
    /// Drop current connections other than the first (control) one, then work normally.
    Recover,
}

impl Proxy {
    pub async fn start(target: u16, budget: usize, after: After) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let left = Arc::new(AtomicI64::new(budget as i64));
        let cut = CancellationToken::new();
        let token = cut.clone();
        tokio::spawn(async move {
            let mut first = true;
            loop {
                let (inbound, _) = tokio::select! {
                    c = listener.accept() => c.unwrap(),
                    _ = token.cancelled(), if after == After::Dead => return,
                };
                let exempt = std::mem::take(&mut first) && after == After::Recover;
                let cut = if exempt || token.is_cancelled() { CancellationToken::new() } else { token.clone() };
                tokio::spawn(relay(inbound, target, left.clone(), cut, token.clone()));
            }
        });
        Self { port, cut }
    }
}

async fn relay(a: TcpStream, target: u16, left: Arc<AtomicI64>, cut: CancellationToken, trigger: CancellationToken) {
    let Ok(b) = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], target))).await else { return };
    let (mut ar, mut aw) = a.into_split();
    let (mut br, mut bw) = b.into_split();
    let up = async {
        let mut buf = vec![0u8; 64 * 1024];
        while let Ok(n @ 1..) = ar.read(&mut buf).await {
            if bw.write_all(&buf[..n]).await.is_err() {
                return;
            }
            if left.fetch_sub(n as i64, Ordering::Relaxed) <= n as i64 {
                trigger.cancel();
                // Let the cut take effect before this connection could end normally.
                tokio::task::yield_now().await;
            }
        }
        let _ = bw.shutdown().await;
    };
    let down = async { tokio::io::copy(&mut br, &mut aw).await };
    tokio::select! {
        _ = async { tokio::join!(up, down) } => {}
        _ = cut.cancelled() => {}
    }
}

/// Relays one connection and stops it once, after `limit` bytes in either direction, until
/// `resume` is notified.
pub struct Gate {
    pub port: u16,
    pub reached: Arc<tokio::sync::Notify>,
    pub resume: Arc<tokio::sync::Notify>,
}

impl Gate {
    pub async fn start(target: u16, limit: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gate = Self {
            port: listener.local_addr().unwrap().port(),
            reached: Default::default(),
            resume: Default::default(),
        };
        let (reached, resume) = (gate.reached.clone(), gate.resume.clone());
        tokio::spawn(async move {
            let (a, _) = listener.accept().await.unwrap();
            let b = TcpStream::connect(("127.0.0.1", target)).await.unwrap();
            let ((mut ar, mut aw), (mut br, mut bw)) = (a.into_split(), b.into_split());
            let pump = async |r: &mut tokio::net::tcp::OwnedReadHalf, w: &mut tokio::net::tcp::OwnedWriteHalf| {
                let mut passed = 0;
                let mut buf = vec![0u8; 64 * 1024];
                while let Ok(n @ 1..) = r.read(&mut buf).await {
                    if passed < limit && passed + n >= limit {
                        reached.notify_one();
                        resume.notified().await;
                    }
                    passed += n;
                    if w.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                let _ = w.shutdown().await;
            };
            tokio::join!(pump(&mut ar, &mut bw), pump(&mut br, &mut aw));
        });
        gate
    }
}
