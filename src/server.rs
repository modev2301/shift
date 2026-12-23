//! The server: accepts TCP, TLS and QUIC on one port and serves authenticated sessions.
//!
//! A *control* stream carries requests. Large files additionally use *data* streams, which name
//! the transfer they belong to by a random 128-bit id, so any number of transfers can run
//! concurrently without further ports.

use crate::auth::{random_bytes, validate_server_token, AuthKey};
use crate::base::FileRange;
use crate::config::{Config, DEFAULT_PORT, MAX_STREAMS};
use crate::error::TransferError;
use crate::file_io::{blocking, open_part};
use crate::integrity::{hash_range, Hash};
use crate::paths::{part_path, resolve_under_root};
use crate::resume::SourceId;
use crate::tls::{self, Fingerprint};
use crate::transfer::framing::*;
use crate::transfer::push::PUSH_CHECK;
use crate::transfer::receiver::{receive_chunk, Buffers};
use crate::transfer::sender::{send_range, SendOptions};
use crate::transport::{listen_quic, listen_tcp, quic_binding, quic_stream, tls_binding, tune_tcp, SocketBuffers};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Time a new connection gets to authenticate.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Connections that have not authenticated yet, per address and in total.
const MAX_PENDING_PER_IP: usize = MAX_STREAMS + 16;
const MAX_PENDING: usize = 4 * MAX_PENDING_PER_IP;
/// First byte of a TLS handshake record. The shift protocol starts with `S`.
const TLS_HANDSHAKE: u8 = 0x16;

#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// Port 0 picks a free port.
    pub listen: SocketAddr,
    pub root: PathBuf,
    pub auth_token: String,
    /// Accept the public default token. For local development only.
    pub allow_default_token: bool,
    /// Require mutual TLS with the certificates in this directory, and refuse plaintext.
    pub tls_dir: Option<PathBuf>,
    /// Where the self-signed identity is kept when `tls_dir` is unset.
    pub state_dir: PathBuf,
    pub max_sessions: usize,
    pub max_sessions_per_ip: usize,
    pub max_file_size: Option<u64>,
    pub allowed_extensions: Option<Vec<String>>,
    pub compress: bool,
    pub chunk_size: Option<usize>,
    pub socket_buffers: SocketBuffers,
}

impl ServerOptions {
    pub fn new(root: impl Into<PathBuf>, auth_token: impl Into<String>, state_dir: impl Into<PathBuf>) -> Self {
        Self {
            listen: SocketAddr::from(([0u16; 8], DEFAULT_PORT)),
            root: root.into(),
            auth_token: auth_token.into(),
            allow_default_token: false,
            tls_dir: None,
            state_dir: state_dir.into(),
            max_sessions: 100,
            max_sessions_per_ip: 10,
            max_file_size: None,
            allowed_extensions: None,
            compress: false,
            chunk_size: None,
            socket_buffers: SocketBuffers::default(),
        }
    }

    pub fn from_config(config: &Config, state_dir: PathBuf) -> Result<Self, TransferError> {
        let s = &config.server;
        let ip: IpAddr = s.address.parse().map_err(|_| {
            TransferError::ConfigError(format!("server.address must be an IP address, got {:?}", s.address))
        })?;
        Ok(Self {
            listen: (ip, s.port).into(),
            max_sessions: s.max_clients,
            max_sessions_per_ip: config.security.max_connections_per_ip,
            max_file_size: s.max_file_size,
            allowed_extensions: s.allowed_extensions.clone(),
            compress: s.enable_compression,
            chunk_size: s.buffer_size,
            socket_buffers: SocketBuffers { send: s.socket_send_buffer_size, recv: s.socket_recv_buffer_size },
            ..Self::new(&s.output_directory, config.auth_token(), state_dir)
        })
    }
}

// ---- limits ----

/// Counts concurrent holders per address and in total.
struct Limiter {
    per_ip: usize,
    total: usize,
    held: Mutex<HashMap<IpAddr, usize>>,
    count: AtomicUsize,
}

struct Slot {
    limiter: Arc<Limiter>,
    ip: IpAddr,
}

impl Limiter {
    fn new(per_ip: usize, total: usize) -> Arc<Self> {
        Arc::new(Self { per_ip, total, held: Mutex::default(), count: AtomicUsize::new(0) })
    }

    fn acquire(self: &Arc<Self>, ip: IpAddr) -> Option<Slot> {
        let mut held = self.held.lock().unwrap();
        // `count` only changes under the lock, so check-then-add is not racy.
        if self.count.load(Ordering::Relaxed) >= self.total || held.get(&ip).is_some_and(|n| *n >= self.per_ip) {
            return None;
        }
        *held.entry(ip).or_default() += 1;
        self.count.fetch_add(1, Ordering::Relaxed);
        Some(Slot { limiter: self.clone(), ip })
    }

    fn busy(&self) -> bool {
        self.count.load(Ordering::Relaxed) * 2 >= self.total
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut held = self.limiter.held.lock().unwrap();
        if let Some(n) = held.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                held.remove(&self.ip);
            }
        }
        self.limiter.count.fetch_sub(1, Ordering::Relaxed);
    }
}

// ---- transfers ----

enum Kind {
    /// Client sends data into a partial file.
    Push,
    /// Client requests ranges.
    Pull(SendOptions),
}

struct Transfer {
    kind: Kind,
    file: Arc<File>,
    size: u64,
    /// Writers hold this for reading; set to true, it guarantees that no write happens any more.
    sealed: RwLock<bool>,
    /// First local failure (disk full, say), reported to streams that attach later.
    failure: Mutex<Option<String>>,
    streams: AtomicUsize,
    cancel: CancellationToken,
}

impl Transfer {
    fn new(kind: Kind, file: File, size: u64) -> Self {
        Self {
            kind,
            file: Arc::new(file),
            size,
            sealed: RwLock::new(false),
            failure: Mutex::default(),
            streams: AtomicUsize::new(0),
            cancel: CancellationToken::new(),
        }
    }

    fn write(&self, data: &[u8], offset: u64) -> Result<(), TransferError> {
        let sealed = self.sealed.read().unwrap();
        if *sealed {
            return Err(proto("transfer is already complete"));
        }
        crate::file_io::write_all_at(&self.file, data, offset).map_err(|e| {
            self.failure.lock().unwrap().get_or_insert_with(|| format!("writing on the server failed: {e}"));
            e.into()
        })
    }
}

/// Keeps a transfer registered, and its destination reserved, while the control stream serves it.
struct Registration {
    state: Arc<State>,
    id: [u8; 16],
    transfer: Arc<Transfer>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.state.transfers.lock().unwrap().remove(&self.id);
        self.transfer.cancel.cancel();
    }
}

struct Reservation {
    state: Arc<State>,
    dest: PathBuf,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.state.destinations.lock().unwrap().remove(&self.dest);
    }
}

struct State {
    root: PathBuf,
    key: Option<AuthKey>,
    /// Plaintext connections are refused.
    require_tls: bool,
    max_file_size: u64,
    allowed_extensions: Option<HashSet<String>>,
    compress: bool,
    chunk_size: Option<usize>,
    sessions: Arc<Limiter>,
    quic_connections: Arc<Limiter>,
    pending: Arc<Limiter>,
    transfers: Mutex<HashMap<[u8; 16], Arc<Transfer>>>,
    /// Files currently being written, so two pushes cannot interleave in one partial file.
    destinations: Mutex<HashSet<PathBuf>>,
}

impl State {
    fn register(self: &Arc<Self>, transfer: Transfer) -> Result<Registration, TransferError> {
        let id = random_bytes()?;
        let transfer = Arc::new(transfer);
        self.transfers.lock().unwrap().insert(id, transfer.clone());
        Ok(Registration { state: self.clone(), id, transfer })
    }

    fn reserve(self: &Arc<Self>, dest: &Path) -> Result<Reservation, TransferError> {
        if !self.destinations.lock().unwrap().insert(dest.to_path_buf()) {
            return Err(TransferError::PathDenied("another transfer is writing this file".into()));
        }
        Ok(Reservation { state: self.clone(), dest: dest.to_path_buf() })
    }

    fn check_push_policy(&self, dest: &Path, size: u64) -> Result<(), TransferError> {
        if size > self.max_file_size {
            return Err(TransferError::PathDenied(format!("file exceeds the limit of {} bytes", self.max_file_size)));
        }
        if let Some(allowed) = &self.allowed_extensions {
            let ext = dest.extension().map(|e| e.to_string_lossy().to_lowercase()).unwrap_or_default();
            if !allowed.contains(&ext) {
                return Err(TransferError::PathDenied(format!("file extension {ext:?} is not accepted")));
            }
        }
        Ok(())
    }
}

/// Address and security properties of a connection.
#[derive(Clone, Copy)]
struct Peer {
    ip: IpAddr,
    channel: Channel,
}

// ---- server ----

pub struct Server {
    state: Arc<State>,
    tcp: TcpListener,
    quic: Option<quinn::Endpoint>,
    tls: Arc<rustls::ServerConfig>,
    fingerprint: Option<Fingerprint>,
}

impl Server {
    /// Validate the configuration and bind. Any TLS or authentication problem is fatal here;
    /// nothing is downgraded.
    pub fn bind(opts: ServerOptions) -> Result<Self, TransferError> {
        let token = validate_server_token(&opts.auth_token, opts.tls_dir.is_some(), opts.allow_default_token)?;
        if token.as_ref().is_some_and(|t| t.len() < crate::auth::RECOMMENDED_TOKEN_LEN) {
            warn!("the auth token is short enough to be guessed; use at least 16 random characters");
        }
        let (tls, fingerprint) = match &opts.tls_dir {
            Some(dir) => (tls::mutual_server_config(dir)?, None),
            None => {
                let (config, print) = tls::self_signed_server_config(&opts.state_dir)?;
                (config, Some(print))
            }
        };
        std::fs::create_dir_all(&opts.root)?;
        let root = opts.root.canonicalize()?;
        let tcp = listen_tcp(opts.listen, &opts.socket_buffers)?;
        let addr = tcp.local_addr()?;
        let quic = listen_quic(addr, tls.clone()).inspect_err(|e| warn!("QUIC disabled, serving TCP only: {e}")).ok();
        let extensions = opts.allowed_extensions.filter(|v| !v.iter().any(|e| e == "*"));
        let state = State {
            root,
            key: token.as_deref().map(AuthKey::new),
            require_tls: opts.tls_dir.is_some(),
            max_file_size: opts.max_file_size.unwrap_or(MAX_FILE_SIZE).min(MAX_FILE_SIZE),
            allowed_extensions: extensions
                .map(|v| v.iter().map(|e| e.trim_start_matches('.').to_lowercase()).collect()),
            compress: opts.compress,
            chunk_size: opts.chunk_size,
            sessions: Limiter::new(opts.max_sessions_per_ip, opts.max_sessions),
            quic_connections: Limiter::new(opts.max_sessions_per_ip, opts.max_sessions),
            pending: Limiter::new(MAX_PENDING_PER_IP, MAX_PENDING),
            transfers: Mutex::default(),
            destinations: Mutex::default(),
        };
        Ok(Self { state: Arc::new(state), tcp, quic, tls, fingerprint })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, TransferError> {
        Ok(self.tcp.local_addr()?)
    }

    pub fn has_quic(&self) -> bool {
        self.quic.is_some()
    }

    /// Fingerprint clients can pin. `None` with mutual TLS, where they verify against the CA.
    pub fn fingerprint(&self) -> Option<Fingerprint> {
        self.fingerprint
    }

    /// Serve until dropped. Dropping the future aborts all connections.
    pub async fn run(self) {
        let mut tasks = JoinSet::new();
        if let Some(endpoint) = self.quic {
            tasks.spawn(accept_quic(self.state.clone(), endpoint));
        }
        let acceptor = tokio_rustls::TlsAcceptor::from(self.tls);
        loop {
            tokio::select! {
                accepted = self.tcp.accept() => match accepted {
                    Ok((stream, addr)) => {
                        let ip = addr.ip().to_canonical();
                        match self.state.pending.acquire(ip) {
                            Some(slot) => {
                                tasks.spawn(serve_tcp(self.state.clone(), stream, ip, acceptor.clone(), slot));
                            }
                            None => warn!(%ip, "too many unauthenticated connections"),
                        }
                    }
                    Err(e) => {
                        // Typically out of file descriptors: back off instead of spinning.
                        warn!("accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                },
                Some(_) = tasks.join_next() => {}
            }
        }
    }
}

async fn serve_tcp(state: Arc<State>, stream: TcpStream, ip: IpAddr, acceptor: tokio_rustls::TlsAcceptor, slot: Slot) {
    tune_tcp(&stream);
    let require_tls = state.require_tls;
    let secure = async {
        let mut first = [0u8; 1];
        if stream.peek(&mut first).await? == 0 {
            return Ok(None);
        }
        let mut channel = Channel { binding: [0; 32], mutual_tls: false };
        if first[0] != TLS_HANDSHAKE {
            if require_tls {
                return Err(TransferError::Tls("plaintext connection refused".into()));
            }
            return Ok(Some((Box::new(stream) as BoxStream, channel)));
        }
        let stream = acceptor.accept(stream).await?;
        channel.binding = tls_binding(stream.get_ref().1)?;
        // The verifier in use when TLS is required accepts only clients with a valid certificate.
        channel.mutual_tls = require_tls;
        Ok(Some((Box::new(stream) as BoxStream, channel)))
    };
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, secure).await {
        Ok(Ok(Some((stream, channel)))) => serve_stream(state, stream, Peer { ip, channel }, slot).await,
        Ok(Ok(None)) => {}
        Ok(Err(e)) => warn!(%ip, "connection rejected: {e}"),
        Err(_) => warn!(%ip, "connection timed out before authenticating"),
    }
}

async fn accept_quic(state: Arc<State>, endpoint: quinn::Endpoint) {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { return };
                // Under load, make clients prove their address before spending resources on them.
                if state.quic_connections.busy() && !incoming.remote_address_validated() {
                    let _ = incoming.retry();
                    continue;
                }
                let ip = incoming.remote_address().ip().to_canonical();
                match state.quic_connections.acquire(ip) {
                    Some(slot) => {
                        tasks.spawn(serve_quic(state.clone(), incoming, ip, slot));
                    }
                    None => {
                        warn!(%ip, "too many QUIC connections");
                        incoming.refuse();
                    }
                }
            }
            Some(_) = tasks.join_next() => {}
        }
    }
}

async fn serve_quic(state: Arc<State>, incoming: quinn::Incoming, ip: IpAddr, _slot: Slot) {
    let conn = match tokio::time::timeout(HANDSHAKE_TIMEOUT, incoming).await {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => return warn!(%ip, "QUIC handshake failed: {e}"),
        Err(_) => return warn!(%ip, "QUIC handshake timed out"),
    };
    let binding = match quic_binding(&conn) {
        Ok(b) => b,
        Err(e) => return warn!(%ip, "{e}"),
    };
    let peer = Peer { ip, channel: Channel { binding, mutual_tls: state.require_tls } };
    let mut streams = JoinSet::new();
    loop {
        // A connection without any stream is idle, or never authenticated. Do not keep it.
        let idle = streams.is_empty();
        tokio::select! {
            accepted = conn.accept_bi() => match accepted {
                Ok((send, recv)) => match state.pending.acquire(ip) {
                    Some(slot) => {
                        streams.spawn(serve_stream(state.clone(), quic_stream(send, recv), peer, slot));
                    }
                    None => warn!(%ip, "too many unauthenticated streams"),
                },
                Err(_) => return,
            },
            Some(_) = streams.join_next() => {}
            _ = tokio::time::sleep(HANDSHAKE_TIMEOUT), if idle => {
                return conn.close(1u8.into(), b"idle");
            }
        }
    }
}

/// Authenticate one stream and serve it. `pending` is released once authenticated.
async fn serve_stream(state: Arc<State>, mut stream: BoxStream, peer: Peer, pending: Slot) {
    let ip = peer.ip;
    let hello = server_handshake(&mut *stream, state.key.as_ref(), &peer.channel);
    let role = match tokio::time::timeout(HANDSHAKE_TIMEOUT, hello).await {
        Ok(Ok(role)) => role,
        Ok(Err(e)) => return warn!(%ip, "rejected: {e}"),
        Err(_) => return warn!(%ip, "timed out before authenticating"),
    };
    drop(pending);
    let result = match role {
        Role::Control => serve_control(&state, &mut stream, ip).await,
        Role::Data(id) => serve_data(&state, &mut stream, id).await,
    };
    if let Err(e) = result {
        warn!(%ip, "{e}");
        let _ = write_error(&mut stream, &public_error(e)).await;
        linger(&mut stream).await;
    }
}

/// Discard input briefly after reporting an error. Closing a TCP socket with unread data resets
/// the connection, which could destroy the error message before the client reads it.
async fn linger(stream: &mut BoxStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _ = stream.shutdown().await;
    let mut sink = vec![0u8; 64 * 1024];
    let drain = async { while matches!(stream.read(&mut sink).await, Ok(n) if n > 0) {} };
    let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;
}

/// Hide local details (paths, OS errors) from clients, except for errors meant for them.
fn public_error(e: TransferError) -> TransferError {
    match e {
        TransferError::Io(_) => proto("internal server error"),
        e => e,
    }
}

async fn serve_control(state: &Arc<State>, s: &mut BoxStream, ip: IpAddr) -> Result<(), TransferError> {
    let _slot = state
        .sessions
        .acquire(ip)
        .ok_or_else(|| TransferError::RemoteError("too many sessions; try again later".into()))?;
    while let Some((ty, len)) = read_header(s).await? {
        let request = match ty {
            frame::PUSH | frame::PULL | frame::MANIFEST => read_payload(s, len).await?,
            _ => return Err(proto(format!("unexpected message {ty}"))),
        };
        // An inner error refuses this request only; an outer one ends the session.
        let refused = match ty {
            frame::PUSH => serve_push(state, s, &request, ip).await?,
            frame::PULL => serve_pull(state, s, &request, ip).await?,
            _ => serve_manifest(state, s, &request).await?,
        };
        if let Err(e) = refused {
            warn!(%ip, "request refused: {e}");
            write_error(s, &public_error(e)).await?;
        }
    }
    Ok(())
}

type Served = Result<Result<(), TransferError>, TransferError>;

/// Does `path` hold exactly this content?
fn has_content(path: &Path, size: u64, hash: &Hash) -> bool {
    let check = || -> Result<bool, TransferError> {
        let meta = std::fs::metadata(path)?;
        Ok(meta.is_file() && meta.len() == size && hash_range(&File::open(path)?, 0, size)? == *hash)
    };
    check().unwrap_or(false)
}

async fn serve_manifest(state: &Arc<State>, s: &mut BoxStream, request: &[u8]) -> Served {
    let mut d = Decoder(request);
    let mut entries = Vec::new();
    while !d.is_empty() {
        entries.push((d.str()?.to_string(), d.u64()?, d.array::<32>()?));
    }
    let root = state.root.clone();
    let check = blocking(move || {
        entries
            .iter()
            .map(|(path, size, hash)| Ok(has_content(&resolve_under_root(&root, path)?, *size, hash) as u8))
            .collect::<Result<Vec<u8>, TransferError>>()
    });
    match with_keepalive(s, async { Ok(check.await) }).await? {
        Ok(flags) => Ok(Ok(write_frame(s, frame::MANIFEST_RESULT, &flags).await?)),
        Err(e) => Ok(Err(e)),
    }
}

async fn serve_push(state: &Arc<State>, s: &mut BoxStream, request: &[u8], ip: IpAddr) -> Served {
    let mut d = Decoder(request);
    let (name, size, flags, hash) = (d.str()?.to_string(), d.u64()?, d.u8()?, d.array::<32>()?);
    d.finish()?;

    enum Prepared {
        Have,
        Need { file: File, existed: bool, dest: PathBuf, reservation: Reservation },
    }
    let prepare = {
        let (state, name) = (state.clone(), name.clone());
        blocking(move || {
            let dest = resolve_under_root(&state.root, &name)?;
            state.check_push_policy(&dest, size)?;
            if dest.is_dir() {
                return Err(TransferError::PathDenied("destination is a directory; end the path with '/'".into()));
            }
            if flags & PUSH_CHECK != 0 && has_content(&dest, size, &hash) {
                return Ok(Prepared::Have);
            }
            let reservation = state.reserve(&dest)?;
            std::fs::create_dir_all(dest.parent().unwrap_or(&state.root))?;
            let (file, existed) = open_part(&part_path(&dest), size)?;
            Ok(Prepared::Need { file, existed, dest, reservation })
        })
    };
    let (file, existed, dest, reservation) = match with_keepalive(s, async { Ok(prepare.await) }).await? {
        Err(e) => return Ok(Err(e)),
        Ok(Prepared::Have) => {
            info!(%ip, file = ?name, "unchanged");
            return Ok(Ok(write_frame(s, frame::PUSH_SKIP, &[]).await?));
        }
        Ok(Prepared::Need { file, existed, dest, reservation }) => (file, existed, dest, reservation),
    };

    let reg = state.register(Transfer::new(Kind::Push, file, size))?;
    write_frame(s, frame::PUSH_READY, &Encoder::default().raw(&reg.id).u8(existed as u8).0).await?;
    let mut bufs = Buffers::default();
    let expected: Hash = loop {
        let (ty, len) = read_header(s).await?.ok_or_else(|| proto(format!("client left while sending {name:?}")))?;
        match ty {
            frame::DATA => receive_into(&reg.transfer, s, len, &mut bufs).await?,
            frame::VERIFY => {
                let ranges = decode_ranges(&read_payload(s, len).await?, size)?;
                let file = reg.transfer.file.clone();
                let verify = blocking(move || {
                    ranges.iter().map(|(r, h)| Ok((hash_range(&file, r.start, r.end)? == *h) as u8)).collect()
                });
                let ok: Vec<u8> = with_keepalive(s, verify).await?;
                write_frame(s, frame::VERIFY_RESULT, &ok).await?;
            }
            frame::FINISH => break Decoder(&read_payload(s, len).await?).array()?,
            _ => return Err(proto(format!("unexpected message {ty} during push"))),
        }
    };

    let transfer = reg.transfer.clone();
    let finalize = blocking(move || {
        // From here on nothing can modify the file we are about to verify and publish.
        *transfer.sealed.write().unwrap() = true;
        transfer.file.sync_all()?;
        let ok = hash_range(&transfer.file, 0, size)? == expected;
        if ok {
            std::fs::rename(part_path(&dest), &dest)?;
        }
        // Held until the rename is done, even if the client disconnects meanwhile.
        drop(reservation);
        Ok(ok)
    });
    let verified = with_keepalive(s, finalize).await?;
    // Retire the id before replying, so that it is dead by the time the client hears back.
    drop(reg);
    if verified {
        write_frame(s, frame::FINISH_OK, &[]).await?;
        info!(%ip, file = ?name, size, "received");
    } else {
        warn!(%ip, file = ?name, "hash mismatch; partial file kept");
        write_frame(s, frame::HASH_MISMATCH, &[]).await?;
    }
    Ok(Ok(()))
}

async fn serve_pull(state: &Arc<State>, s: &mut BoxStream, request: &[u8], ip: IpAddr) -> Served {
    let mut d = Decoder(request);
    let (name, compress) = (d.str()?.to_string(), d.u8()? == 1);
    d.finish()?;
    let open = {
        let (state, name) = (state.clone(), name.clone());
        blocking(move || {
            let path = resolve_under_root(&state.root, &name)?;
            // Checked before opening: opening a FIFO would block.
            if !std::fs::metadata(&path).is_ok_and(|m| m.is_file()) {
                return Err(TransferError::FileNotFound(name.into()));
            }
            let file = File::open(&path)?;
            let id = SourceId::of(&file.metadata()?);
            Ok((file, id, crate::utils::is_file_compressible(&path)))
        })
    };
    let (file, source, compressible) = match open.await {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let opts = SendOptions::new(state.chunk_size, compress && state.compress && compressible);
    let reg = state.register(Transfer::new(Kind::Pull(opts), file, source.size))?;
    let hash_task = {
        let transfer = reg.transfer.clone();
        // Runs alongside the transfer, so that the client need not wait for it up front.
        tokio::spawn(blocking(move || hash_range(&transfer.file, 0, transfer.size)))
    };
    let info = Encoder::default().raw(&reg.id).u64(source.size).u64(source.mtime_ns as u64);
    write_frame(s, frame::PULL_INFO, &info.0).await?;
    loop {
        let (ty, len) = read_header(s).await?.ok_or_else(|| proto(format!("client left while pulling {name:?}")))?;
        match ty {
            frame::REQUEST => serve_request(&reg.transfer, opts, s, len).await?,
            frame::PULL_DONE if len == 0 => break,
            _ => return Err(proto(format!("unexpected message {ty} during pull"))),
        }
    }
    let hash =
        with_keepalive(s, async { hash_task.await.map_err(|e| TransferError::Io(std::io::Error::other(e)))? }).await?;
    drop(reg);
    write_frame(s, frame::PULL_DONE, &hash).await?;
    info!(%ip, file = ?name, size = source.size, "served");
    Ok(Ok(()))
}

async fn receive_into(
    transfer: &Arc<Transfer>,
    s: &mut BoxStream,
    len: usize,
    bufs: &mut Buffers,
) -> Result<(), TransferError> {
    let t = transfer.clone();
    receive_chunk(s, len, FileRange::new(0, transfer.size), bufs, move |data, offset| t.write(data, offset)).await?;
    Ok(())
}

async fn serve_request(
    transfer: &Transfer,
    opts: SendOptions,
    s: &mut BoxStream,
    len: usize,
) -> Result<(), TransferError> {
    let payload = read_payload(s, len).await?;
    let range = Decoder(&payload).range(transfer.size)?;
    send_range(s, &transfer.file, range, opts, |_| {}).await?;
    Ok(())
}

/// Serve a data stream until the client ends it or the transfer goes away.
async fn serve_data(state: &Arc<State>, s: &mut BoxStream, id: [u8; 16]) -> Result<(), TransferError> {
    let transfer = state.transfers.lock().unwrap().get(&id).cloned();
    let transfer = transfer.ok_or_else(|| proto("unknown transfer"))?;
    if let Some(e) = transfer.failure.lock().unwrap().clone() {
        return Err(TransferError::RemoteError(e));
    }
    struct Attached<'a>(&'a AtomicUsize);
    impl Drop for Attached<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }
    let count = transfer.streams.fetch_add(1, Ordering::Relaxed);
    let _attached = Attached(&transfer.streams);
    if count >= MAX_STREAMS {
        return Err(proto("too many data streams"));
    }

    let mut bufs = Buffers::default();
    let serve = async {
        while let Some((ty, len)) = read_header(s).await? {
            match (ty, &transfer.kind) {
                (frame::DATA, Kind::Push) => receive_into(&transfer, s, len, &mut bufs).await?,
                (frame::REQUEST, Kind::Pull(opts)) => serve_request(&transfer, *opts, s, len).await?,
                (frame::END, Kind::Push) if len == 0 => return write_frame(s, frame::END, &[]).await,
                (frame::END, Kind::Pull(_)) if len == 0 => return Ok(()),
                _ => return Err(proto(format!("unexpected message {ty} on data stream"))),
            }
        }
        Ok(())
    };
    tokio::select! {
        r = serve => r,
        _ = transfer.cancel.cancelled() => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limiter_counts_per_ip_and_total() {
        let l = Limiter::new(2, 3);
        let (a, b): (IpAddr, IpAddr) = ([1, 1, 1, 1].into(), [2, 2, 2, 2].into());
        let s1 = l.acquire(a).unwrap();
        let _s2 = l.acquire(a).unwrap();
        assert!(l.acquire(a).is_none());
        let _s3 = l.acquire(b).unwrap();
        assert!(l.acquire(b).is_none(), "total reached");
        drop(s1);
        assert!(l.acquire(b).is_some());
        assert!(l.held.lock().unwrap().len() <= 2);
    }

    #[test]
    fn sealed_transfer_rejects_writes() {
        let f = tempfile::tempfile().unwrap();
        let t = Transfer::new(Kind::Push, f, 4);
        t.write(b"ab", 0).unwrap();
        *t.sealed.write().unwrap() = true;
        assert!(t.write(b"cd", 2).is_err());
    }
}
