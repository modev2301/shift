//! Sockets and connections: plain TCP and TLS over TCP, on one port.
//!
//! Both yield the same thing: a [`BoxStream`] plus the [`Channel`] properties that the
//! authentication handshake is bound to.

use crate::auth::AuthKey;
use crate::error::TransferError;
use crate::tls::{self, ServerTrust, EXPORTER_LABEL};
use crate::transfer::framing::{client_handshake, BoxStream, Channel, Role};
use rustls::pki_types::ServerName;
use socket2::{Domain, Protocol, SockRef, Socket, TcpKeepalive, Type};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

fn net(what: impl std::fmt::Display) -> impl FnOnce(std::io::Error) -> TransferError {
    move |e| TransferError::NetworkError(format!("{what}: {e}"))
}

/// Explicit socket buffer sizes; `None` keeps kernel autotuning.
#[derive(Debug, Clone, Copy, Default)]
pub struct SocketBuffers {
    pub send: Option<usize>,
    pub recv: Option<usize>,
}

impl SocketBuffers {
    fn apply(&self, s: &SockRef<'_>) -> std::io::Result<()> {
        if let Some(n) = self.send {
            s.set_send_buffer_size(n)?;
        }
        if let Some(n) = self.recv {
            s.set_recv_buffer_size(n)?;
        }
        Ok(())
    }
}

/// Per-connection tuning. Failures are harmless, so they are ignored.
pub fn tune_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let s = SockRef::from(stream);
    let keepalive = TcpKeepalive::new().with_time(Duration::from_secs(30)).with_interval(Duration::from_secs(10));
    let _ = s.set_tcp_keepalive(&keepalive);
    // BBR copes better with lossy long-distance links. Pointless on loopback.
    #[cfg(target_os = "linux")]
    if stream.peer_addr().is_ok_and(|a| !a.ip().to_canonical().is_loopback()) {
        let _ = s.set_tcp_congestion(b"bbr");
    }
}

/// Bind a socket, dual-stack for `::`. Falls back to IPv4 where IPv6 is unavailable.
fn bind_socket(addr: SocketAddr, bufs: &SocketBuffers) -> std::io::Result<Socket> {
    let bind = |addr: SocketAddr| {
        let s = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        if addr.ip() == IpAddr::V6(Ipv6Addr::UNSPECIFIED) {
            s.set_only_v6(false)?;
        }
        // On Windows SO_REUSEADDR would let another process hijack the port.
        #[cfg(unix)]
        s.set_reuse_address(true)?;
        bufs.apply(&SockRef::from(&s))?;
        s.bind(&addr.into())?;
        s.set_nonblocking(true)?;
        Ok(s)
    };
    bind(addr).or_else(|e: std::io::Error| {
        if addr.ip() != IpAddr::V6(Ipv6Addr::UNSPECIFIED) || e.kind() == std::io::ErrorKind::AddrInUse {
            return Err(e);
        }
        bind((Ipv4Addr::UNSPECIFIED, addr.port()).into())
    })
}

pub fn listen_tcp(addr: SocketAddr, bufs: &SocketBuffers) -> Result<TcpListener, TransferError> {
    bind_socket(addr, bufs)
        .and_then(|s| {
            s.listen(1024)?;
            TcpListener::from_std(s.into())
        })
        .map_err(net(format!("cannot listen on TCP {addr}")))
}

pub fn tls_binding<Data>(conn: &rustls::ConnectionCommon<Data>) -> Result<[u8; 32], TransferError> {
    conn.export_keying_material([0u8; 32], EXPORTER_LABEL, Some(&[]))
        .map_err(|e| TransferError::Tls(format!("TLS keying material: {e}")))
}

// ---- client ----

#[derive(Debug, Clone)]
pub struct ConnectOptions {
    pub token: Option<String>,
    /// `None`: plaintext TCP, which servers refuse unless told otherwise.
    pub trust: Option<ServerTrust>,
    pub socket_buffers: SocketBuffers,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self { token: None, trust: Some(ServerTrust::Token), socket_buffers: SocketBuffers::default() }
    }
}

/// Opens authenticated streams to one server.
pub struct Connector {
    host: String,
    addrs: Vec<SocketAddr>,
    key: Option<AuthKey>,
    tls: Option<Arc<rustls::ClientConfig>>,
    mutual_tls: bool,
    bufs: SocketBuffers,
    /// The address that worked, so that all streams of a transfer take the same path.
    chosen: Mutex<Option<SocketAddr>>,
}

impl Connector {
    pub async fn new(host: &str, port: u16, opts: &ConnectOptions) -> Result<Self, TransferError> {
        let addrs: Vec<_> = tokio::net::lookup_host((host, port)).await.map_err(net(host))?.collect();
        if addrs.is_empty() {
            return Err(TransferError::NetworkError(format!("{host}: no address found")));
        }
        Ok(Self {
            host: host.to_string(),
            addrs,
            key: opts.token.as_deref().filter(|t| !t.is_empty()).map(AuthKey::new),
            tls: opts.trust.as_ref().map(tls::client_config).transpose()?,
            mutual_tls: matches!(opts.trust, Some(ServerTrust::MutualTls(_))),
            bufs: opts.socket_buffers,
            chosen: Mutex::new(None),
        })
    }

    /// Name of the transport in use, for reports.
    pub fn transport_name(&self) -> &'static str {
        if self.tls.is_some() {
            "tcp+tls"
        } else {
            "tcp"
        }
    }

    /// Open a stream and authenticate. Returns the measured round-trip time.
    pub async fn open(&self, role: Role) -> Result<(BoxStream, Duration), TransferError> {
        let (mut stream, binding) = self.connect().await?;
        let channel = Channel { binding, mutual_tls: self.mutual_tls };
        let rtt =
            tokio::time::timeout(HANDSHAKE_TIMEOUT, client_handshake(&mut *stream, role, self.key.as_ref(), &channel))
                .await?
                .map_err(|e| match e {
                    // All a server says to a plaintext client it does not want is goodbye.
                    TransferError::NetworkError(e) if self.tls.is_none() => {
                        TransferError::NetworkError(format!("{e}; the server may not allow plaintext connections"))
                    }
                    e => e,
                })?;
        Ok((stream, rtt))
    }

    async fn connect(&self) -> Result<(BoxStream, [u8; 32]), TransferError> {
        let stream = self.connect_any().await?;
        let Some(config) = &self.tls else {
            return Ok((Box::new(stream), [0; 32]));
        };
        let connector = tokio_rustls::TlsConnector::from(config.clone());
        let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, connector.connect(self.server_name()?, stream))
            .await?
            .map_err(|e| TransferError::Tls(format!("handshake with {}: {e}", self.host)))?;
        let binding = tls_binding(stream.get_ref().1)?;
        Ok((Box::new(stream), binding))
    }

    /// Connect to the address that worked before, or else to the first that does.
    async fn connect_any(&self) -> Result<TcpStream, TransferError> {
        // Held only while choosing, so later connects are not serialised.
        let mut chosen = self.chosen.lock().await;
        if let Some(addr) = *chosen {
            drop(chosen);
            return self.connect_tcp(addr).await;
        }
        let mut last = None;
        for &addr in &self.addrs {
            match self.connect_tcp(addr).await {
                Ok(s) => {
                    *chosen = Some(addr);
                    return Ok(s);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("addrs is not empty"))
    }

    fn server_name(&self) -> Result<ServerName<'static>, TransferError> {
        ServerName::try_from(self.host.clone()).map_err(|_| TransferError::Tls(format!("invalid host {}", self.host)))
    }

    async fn connect_tcp(&self, addr: SocketAddr) -> Result<TcpStream, TransferError> {
        let what = || format!("connecting to {addr}");
        let socket = if addr.is_ipv4() { tokio::net::TcpSocket::new_v4() } else { tokio::net::TcpSocket::new_v6() }
            .map_err(net(what()))?;
        self.bufs.apply(&SockRef::from(&socket)).map_err(net("socket buffers"))?;
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, socket.connect(addr))
            .await
            .map_err(|_| TransferError::NetworkError(format!("{}: timed out", what())))?
            .map_err(net(what()))?;
        tune_tcp(&stream);
        Ok(stream)
    }
}
