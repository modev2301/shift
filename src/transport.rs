//! Sockets and connections: plain TCP, TLS over TCP, and QUIC, all on one port number.
//!
//! Every transport yields the same thing: a [`BoxStream`] plus the [`Channel`] properties that the
//! authentication handshake is bound to.

use crate::auth::AuthKey;
use crate::error::TransferError;
use crate::tls::{self, ServerTrust, EXPORTER_LABEL};
use crate::transfer::framing::{client_handshake, BoxStream, Channel, Role};
use quinn::{Endpoint, EndpointConfig, TransportConfig, VarInt};
use rustls::pki_types::ServerName;
use socket2::{Domain, Protocol, SockRef, Socket, TcpKeepalive, Type};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Shorter: where UDP is blocked, this delays the fallback to TCP.
const QUIC_CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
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
fn bind_socket(addr: SocketAddr, ty: Type, proto: Protocol, bufs: &SocketBuffers) -> std::io::Result<Socket> {
    let bind = |addr: SocketAddr| {
        let s = Socket::new(Domain::for_address(addr), ty, Some(proto))?;
        if addr.ip() == IpAddr::V6(Ipv6Addr::UNSPECIFIED) {
            s.set_only_v6(false)?;
        }
        // On Windows SO_REUSEADDR would let another process hijack the port.
        #[cfg(unix)]
        if ty == Type::STREAM {
            s.set_reuse_address(true)?;
        }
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
    bind_socket(addr, Type::STREAM, Protocol::TCP, bufs)
        .and_then(|s| {
            s.listen(1024)?;
            TcpListener::from_std(s.into())
        })
        .map_err(net(format!("cannot listen on TCP {addr}")))
}

fn quic_transport_config() -> Arc<TransportConfig> {
    const MIB: u32 = 1024 * 1024;
    let mut t = TransportConfig::default();
    t.max_concurrent_uni_streams(0u8.into());
    t.max_concurrent_bidi_streams((crate::config::MAX_STREAMS as u32 + 8).into());
    t.stream_receive_window((16 * MIB).into());
    t.receive_window((64 * MIB).into());
    t.send_window(64 * MIB as u64);
    t.keep_alive_interval(Some(Duration::from_secs(5)));
    t.max_idle_timeout(Some(VarInt::from_u32(30_000).into()));
    // All streams share the connection's congestion window. With quinn's default, CUBIC, 0.1% packet
    // loss at 40 ms RTT holds the whole transfer to about 2 MiB/s; BBR fills the link.
    t.congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default()));
    Arc::new(t)
}

/// Bind the QUIC endpoint.
pub fn listen_quic(addr: SocketAddr, tls: Arc<rustls::ServerConfig>) -> Result<Endpoint, TransferError> {
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .map_err(|e| TransferError::Tls(format!("QUIC server config: {e}")))?;
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    config.transport_config(quic_transport_config());
    bind_socket(addr, Type::DGRAM, Protocol::UDP, &SocketBuffers::default())
        .and_then(|s| Endpoint::new(EndpointConfig::default(), Some(config), s.into(), Arc::new(quinn::TokioRuntime)))
        .map_err(net(format!("cannot listen on UDP {addr}")))
}

/// One bidirectional QUIC stream. The halves are independent, so reading never blocks writing.
pub fn quic_stream(send: quinn::SendStream, recv: quinn::RecvStream) -> BoxStream {
    Box::new(tokio::io::join(recv, send))
}

pub fn quic_binding(conn: &quinn::Connection) -> Result<[u8; 32], TransferError> {
    let mut out = [0u8; 32];
    conn.export_keying_material(&mut out, EXPORTER_LABEL, &[])
        .map_err(|_| TransferError::Tls("QUIC keying material unavailable".into()))?;
    Ok(out)
}

pub fn tls_binding<Data>(conn: &rustls::ConnectionCommon<Data>) -> Result<[u8; 32], TransferError> {
    conn.export_keying_material([0u8; 32], EXPORTER_LABEL, Some(&[]))
        .map_err(|e| TransferError::Tls(format!("TLS keying material: {e}")))
}

// ---- client ----

#[derive(Debug, Clone, Default)]
pub struct ConnectOptions {
    pub token: Option<String>,
    /// `None`: plaintext TCP.
    pub trust: Option<ServerTrust>,
    /// With `trust`: use TLS over TCP instead of trying QUIC first.
    pub force_tcp: bool,
    pub socket_buffers: SocketBuffers,
}

struct Quic {
    endpoint: Endpoint,
    conn: quinn::Connection,
}

enum Route {
    Tcp(SocketAddr),
    Quic(Quic),
}

/// Opens authenticated streams to one server.
pub struct Connector {
    host: String,
    addrs: Vec<SocketAddr>,
    key: Option<AuthKey>,
    tls: Option<Arc<rustls::ClientConfig>>,
    mutual_tls: bool,
    force_tcp: bool,
    bufs: SocketBuffers,
    /// Chosen on first use and kept, so that all streams of a transfer take the same path.
    route: Mutex<Option<Route>>,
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
            force_tcp: opts.force_tcp || opts.trust.is_none(),
            bufs: opts.socket_buffers,
            route: Mutex::new(None),
        })
    }

    /// Name of the transport in use, for reports.
    pub async fn transport_name(&self) -> &'static str {
        match (&*self.route.lock().await, &self.tls) {
            (Some(Route::Quic(_)), _) => "quic",
            (_, Some(_)) => "tcp+tls",
            (_, None) => "tcp",
        }
    }

    /// Open a stream and authenticate. Returns the measured round-trip time.
    pub async fn open(&self, role: Role) -> Result<(BoxStream, Duration), TransferError> {
        let (mut stream, binding) = self.connect().await?;
        let channel = Channel { binding, mutual_tls: self.mutual_tls };
        let rtt =
            tokio::time::timeout(HANDSHAKE_TIMEOUT, client_handshake(&mut *stream, role, self.key.as_ref(), &channel))
                .await??;
        Ok((stream, rtt))
    }

    async fn connect(&self) -> Result<(BoxStream, [u8; 32]), TransferError> {
        // Held only while picking a route; concurrent TCP connects are not serialised.
        let (tcp_addr, first) = {
            let mut route = self.route.lock().await;
            let lost = matches!(&*route, Some(Route::Quic(q)) if q.conn.close_reason().is_some());
            let mut first = None;
            if route.is_none() || lost {
                // A transfer that lost its QUIC connection reconnects with QUIC, not TCP.
                let (picked, stream) = self.pick_route(lost).await?;
                *route = Some(picked);
                first = stream;
            }
            match route.as_ref().expect("just set") {
                Route::Tcp(addr) => (*addr, first),
                Route::Quic(q) => {
                    let conn = q.conn.clone();
                    drop(route);
                    let (send, recv) =
                        conn.open_bi().await.map_err(|e| TransferError::NetworkError(format!("QUIC: {e}")))?;
                    return Ok((quic_stream(send, recv), quic_binding(&conn)?));
                }
            }
        };
        let stream = match first {
            Some(s) => s,
            None => self.connect_tcp(tcp_addr).await?,
        };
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

    fn server_name(&self) -> Result<ServerName<'static>, TransferError> {
        ServerName::try_from(self.host.clone()).map_err(|_| TransferError::Tls(format!("invalid host {}", self.host)))
    }

    /// Decide between QUIC and TCP. For TCP, also returns the connection that proved it works.
    async fn pick_route(&self, quic_only: bool) -> Result<(Route, Option<TcpStream>), TransferError> {
        if let (false, Some(tls)) = (self.force_tcp, &self.tls) {
            match self.connect_quic(tls).await {
                Ok(q) => return Ok((Route::Quic(q), None)),
                Err(e) if quic_only || !e.is_transient() => return Err(e),
                // The fallback is TLS with the same verification, never plaintext.
                Err(e) => tracing::info!("QUIC unavailable ({e}); using TLS over TCP"),
            }
        }
        let mut last = None;
        for &addr in &self.addrs {
            match self.connect_tcp(addr).await {
                Ok(s) => return Ok((Route::Tcp(addr), Some(s))),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("addrs is not empty"))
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

    async fn connect_quic(&self, tls: &Arc<rustls::ClientConfig>) -> Result<Quic, TransferError> {
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls.clone())
            .map_err(|e| TransferError::Tls(format!("QUIC client config: {e}")))?;
        let mut config = quinn::ClientConfig::new(Arc::new(crypto));
        config.transport_config(quic_transport_config());
        let mut last = None;
        for &addr in &self.addrs {
            let local: SocketAddr =
                if addr.is_ipv4() { (Ipv4Addr::UNSPECIFIED, 0).into() } else { (Ipv6Addr::UNSPECIFIED, 0).into() };
            let endpoint = Endpoint::client(local).map_err(net("QUIC socket"))?;
            let connecting = endpoint
                .connect_with(config.clone(), addr, &self.host)
                .map_err(|e| TransferError::NetworkError(format!("QUIC: {e}")))?;
            match tokio::time::timeout(QUIC_CONNECT_TIMEOUT, connecting).await {
                Ok(Ok(conn)) => return Ok(Quic { endpoint, conn }),
                // Certificate problems must surface, not trigger a fallback.
                Ok(Err(quinn::ConnectionError::TransportError(e))) => {
                    return Err(TransferError::Tls(format!("QUIC handshake with {}: {e}", self.host)))
                }
                Ok(Err(e)) => last = Some(TransferError::NetworkError(format!("QUIC to {addr}: {e}"))),
                Err(_) => last = Some(TransferError::NetworkError(format!("QUIC to {addr}: timed out"))),
            }
        }
        Err(last.expect("addrs is not empty"))
    }

    /// Close the QUIC connection, if any, letting the server know.
    pub async fn close(&self) {
        if let Some(Route::Quic(q)) = self.route.lock().await.take() {
            q.conn.close(0u8.into(), b"done");
            let _ = tokio::time::timeout(Duration::from_secs(1), q.endpoint.wait_idle()).await;
        }
    }
}
