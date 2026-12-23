//! Wire format, protocol version 2. See `docs/PROTOCOL.md`.
//!
//! A connection to the server's single port starts with a mutual
//! authentication handshake, then carries frames: `type (u8) | length (u32 LE) | payload`.
//! Every length is checked against a hard limit before anything is allocated.

use crate::auth::{random_bytes, AuthKey, ChannelBinding, Side, Transcript, NONCE_LEN, PROOF_LEN};
use crate::base::FileRange;
use crate::error::TransferError;
use crate::integrity::Hash;
use std::future::Future;
use std::io::IoSlice;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAGIC: [u8; 4] = *b"SHFT";
pub const VERSION: u8 = 2;

/// Largest control frame. Bounds manifests, range lists and paths.
pub const MAX_CONTROL_FRAME: usize = 1024 * 1024;
/// Largest amount of file data in one frame.
pub const MAX_CHUNK: usize = 8 * 1024 * 1024;
pub const MIN_CHUNK: usize = 64 * 1024;
pub const DEFAULT_CHUNK: usize = 1024 * 1024;
/// Far beyond real files, but low enough that offset arithmetic cannot overflow.
pub const MAX_FILE_SIZE: u64 = 1 << 60;

/// A peer making no progress for this long is considered gone.
pub const IO_TIMEOUT: Duration = Duration::from_secs(60);
/// Interval of `KEEPALIVE` frames while the server hashes.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send + Sync {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + Sync> Stream for T {}
pub type BoxStream = Box<dyn Stream>;

pub mod frame {
    pub const ERROR: u8 = 1;
    pub const KEEPALIVE: u8 = 2;
    /// C->S: offer a file.
    pub const PUSH: u8 = 10;
    /// S->C: identical file already present.
    pub const PUSH_SKIP: u8 = 11;
    /// S->C: send it; carries the transfer id.
    pub const PUSH_READY: u8 = 12;
    /// S->C: the server's file has the same size. Offer it again with its hash.
    pub const PUSH_COMPARE: u8 = 18;
    /// C->S: ranges believed complete, with hashes.
    pub const VERIFY: u8 = 13;
    /// S->C: one byte per range, 1 = verified.
    pub const VERIFY_RESULT: u8 = 14;
    /// C->S: all data sent; whole-file hash.
    pub const FINISH: u8 = 15;
    pub const FINISH_OK: u8 = 16;
    pub const HASH_MISMATCH: u8 = 17;
    /// C->S: request a file.
    pub const PULL: u8 = 20;
    pub const PULL_INFO: u8 = 21;
    /// C->S: send this range on this stream.
    pub const REQUEST: u8 = 22;
    /// C->S: all ranges received. S->C: whole-file hash.
    pub const PULL_DONE: u8 = 23;
    /// S->C: the client's copy is identical.
    pub const PULL_SKIP: u8 = 24;
    /// S->C: the client's copy has the same size. Ask again with its hash.
    pub const PULL_COMPARE: u8 = 35;
    /// C->S: which of these files are needed, judging by size and modification time?
    pub const QUICK_CHECK: u8 = 36;
    pub const QUICK_CHECK_RESULT: u8 = 37;
    /// C->S: which of these files are needed?
    pub const MANIFEST: u8 = 30;
    /// S->C: one byte per file, 1 = already have it.
    pub const MANIFEST_RESULT: u8 = 31;
    /// S->C, after `PUSH_READY` or `PULL_INFO`: hashes of the blocks of the server's file.
    pub const SIGNATURE: u8 = 51;
    /// C->S, during a push: copy these parts from the old version.
    pub const COPY: u8 = 53;
    /// C->S: a whole small file.
    pub const PUT: u8 = 25;
    pub const PUT_OK: u8 = 26;
    /// C->S: request a whole small file.
    pub const GET: u8 = 27;
    pub const GET_FILE: u8 = 28;
    /// S->C: use `PULL` for this one.
    pub const GET_TOO_LARGE: u8 = 29;
    /// C->S: list a directory.
    pub const LIST: u8 = 32;
    /// S->C: some of the entries.
    pub const LIST_ENTRIES: u8 = 33;
    /// S->C: listing complete; number of entries left out.
    pub const LIST_END: u8 = 34;
    /// File data, either direction.
    pub const DATA: u8 = 40;
    /// C->S: no more ranges on this data stream. Echoed once everything is written.
    pub const END: u8 = 41;
}

pub fn proto(msg: impl Into<String>) -> TransferError {
    TransferError::ProtocolError(msg.into())
}

fn net(e: std::io::Error) -> TransferError {
    TransferError::NetworkError(e.to_string())
}

/// Fail with a (retryable) timeout if `fut` makes no progress in [`IO_TIMEOUT`].
pub async fn timed<T>(fut: impl Future<Output = Result<T, TransferError>>) -> Result<T, TransferError> {
    tokio::time::timeout(IO_TIMEOUT, fut).await?
}

// ---- payload encoding ----

/// Little-endian payload builder.
#[derive(Default)]
pub struct Encoder(pub Vec<u8>);

impl Encoder {
    pub fn u8(mut self, v: u8) -> Self {
        self.0.push(v);
        self
    }
    pub fn u16(mut self, v: u16) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn u64(mut self, v: u64) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn raw(mut self, v: &[u8]) -> Self {
        self.0.extend_from_slice(v);
        self
    }
    /// Length-prefixed (u16) string. The caller must have checked the length.
    pub fn str(self, v: &str) -> Self {
        debug_assert!(v.len() <= u16::MAX as usize);
        self.u16(v.len() as u16).raw(v.as_bytes())
    }
}

/// Bounds-checked payload reader. Never allocates more than the payload holds.
pub struct Decoder<'a>(pub &'a [u8]);

impl<'a> Decoder<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], TransferError> {
        let (head, tail) = self.0.split_at_checked(n).ok_or_else(|| proto("truncated message"))?;
        self.0 = tail;
        Ok(head)
    }
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], TransferError> {
        Ok(self.take(N)?.try_into().expect("length checked"))
    }
    pub fn u8(&mut self) -> Result<u8, TransferError> {
        Ok(self.array::<1>()?[0])
    }
    pub fn u16(&mut self) -> Result<u16, TransferError> {
        self.array().map(u16::from_le_bytes)
    }
    pub fn u64(&mut self) -> Result<u64, TransferError> {
        self.array().map(u64::from_le_bytes)
    }
    pub fn str(&mut self) -> Result<&'a str, TransferError> {
        let n = self.u16()? as usize;
        std::str::from_utf8(self.take(n)?).map_err(|_| proto("invalid UTF-8"))
    }
    /// A range that is non-empty and lies within a file of `size` bytes.
    pub fn range(&mut self, size: u64) -> Result<FileRange, TransferError> {
        let r = FileRange::new(self.u64()?, self.u64()?);
        if r.start >= r.end || r.end > size {
            return Err(proto("range outside file"));
        }
        Ok(r)
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn finish(self) -> Result<(), TransferError> {
        self.is_empty().then_some(()).ok_or_else(|| proto("trailing bytes in message"))
    }
}

pub fn encode_ranges(ranges: &[(FileRange, Hash)]) -> Vec<u8> {
    ranges.iter().fold(Encoder::default(), |e, (r, h)| e.u64(r.start).u64(r.end).raw(h)).0
}

/// Decode a `VERIFY` list. Ranges must be ascending and disjoint, which caps the hashing work a
/// single request can cause at one pass over the file.
pub fn decode_ranges(payload: &[u8], size: u64) -> Result<Vec<(FileRange, Hash)>, TransferError> {
    let mut d = Decoder(payload);
    let mut out = Vec::new();
    let mut pos = 0;
    while !d.is_empty() {
        let r = d.range(size)?;
        if r.start < pos {
            return Err(proto("ranges overlap or are out of order"));
        }
        pos = r.end;
        out.push((r, d.array()?));
    }
    Ok(out)
}

// ---- frames ----

/// Write all slices, using vectored writes to avoid copying them together.
async fn write_all_vectored<W: AsyncWrite + Unpin>(w: &mut W, mut bufs: &mut [IoSlice<'_>]) -> std::io::Result<()> {
    IoSlice::advance_slices(&mut bufs, 0);
    while !bufs.is_empty() {
        match w.write_vectored(bufs).await? {
            0 => return Err(std::io::ErrorKind::WriteZero.into()),
            n => IoSlice::advance_slices(&mut bufs, n),
        }
    }
    Ok(())
}

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, ty: u8, payload: &[u8]) -> Result<(), TransferError> {
    if payload.len() > MAX_CONTROL_FRAME {
        return Err(proto("control message too large"));
    }
    let mut header = [ty, 0, 0, 0, 0];
    header[1..].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    timed(async {
        write_all_vectored(w, &mut [IoSlice::new(&header), IoSlice::new(payload)]).await.map_err(net)?;
        w.flush().await.map_err(net)
    })
    .await
}

/// Add a frame to `buf`, to send several at once with [`write_all_timed`].
pub fn append_frame(buf: &mut Vec<u8>, ty: u8, payload: &[u8]) -> Result<(), TransferError> {
    if payload.len() > MAX_CONTROL_FRAME {
        return Err(proto("control message too large"));
    }
    buf.push(ty);
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
    Ok(())
}

/// Write everything. The timeout applies to each write, so slow links are fine.
pub async fn write_all_timed<W: AsyncWrite + Unpin>(w: &mut W, mut buf: &[u8]) -> Result<(), TransferError> {
    while !buf.is_empty() {
        match timed(async { w.write(buf).await.map_err(net) }).await? {
            0 => return Err(TransferError::NetworkError("connection closed".into())),
            n => buf = &buf[n..],
        }
    }
    timed(async { w.flush().await.map_err(net) }).await
}

/// Read a frame header, or `None` if the peer closed the stream between frames.
pub async fn read_header<R: AsyncRead + Unpin>(r: &mut R) -> Result<Option<(u8, usize)>, TransferError> {
    let mut h = [0u8; 5];
    if r.read(&mut h[..1]).await.map_err(net)? == 0 {
        return Ok(None);
    }
    timed(async { r.read_exact(&mut h[1..]).await.map_err(net) }).await?;
    Ok(Some((h[0], u32::from_le_bytes([h[1], h[2], h[3], h[4]]) as usize)))
}

/// Read the payload of a control frame.
pub async fn read_payload<R: AsyncRead + Unpin>(r: &mut R, len: usize) -> Result<Vec<u8>, TransferError> {
    if len > MAX_CONTROL_FRAME {
        return Err(proto(format!("control message of {len} bytes exceeds limit")));
    }
    let mut buf = vec![0u8; len];
    timed(async { r.read_exact(&mut buf).await.map_err(net) }).await?;
    Ok(buf)
}

pub async fn write_error<W: AsyncWrite + Unpin>(w: &mut W, e: &TransferError) -> Result<(), TransferError> {
    write_frame(w, frame::ERROR, error_message(e).as_bytes()).await
}

pub fn error_message(e: &TransferError) -> String {
    let msg = match e {
        // The client adds its own "remote" prefix.
        TransferError::RemoteError(m) => m.clone(),
        e => e.to_string(),
    };
    msg.chars().take(1000).collect()
}

/// Client side: turn the payload of an `ERROR` frame into an error.
pub async fn read_error<R: AsyncRead + Unpin>(r: &mut R, len: usize) -> TransferError {
    match read_payload(r, len).await {
        // Strip control characters: this ends up on a terminal.
        Ok(p) => TransferError::RemoteError(String::from_utf8_lossy(&p).chars().filter(|c| !c.is_control()).collect()),
        Err(e) => e,
    }
}

/// Client side: read the next reply, skipping keepalives and surfacing server errors.
pub async fn read_reply<R: AsyncRead + Unpin>(r: &mut R) -> Result<(u8, Vec<u8>), TransferError> {
    loop {
        let (ty, len) = timed(read_header(r))
            .await?
            .ok_or_else(|| TransferError::NetworkError("server closed the connection".into()))?;
        match ty {
            frame::KEEPALIVE if len == 0 => {}
            frame::ERROR => return Err(read_error(r, len).await),
            _ => return Ok((ty, read_payload(r, len).await?)),
        }
    }
}

/// Server side: run slow work while keeping the client's read timeout from firing. Also notices a
/// client that went away.
pub async fn with_keepalive<T, W: AsyncWrite + Unpin>(
    w: &mut W,
    work: impl Future<Output = Result<T, TransferError>>,
) -> Result<T, TransferError> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            out = &mut work => return out,
            _ = tokio::time::sleep(KEEPALIVE_INTERVAL) => write_frame(w, frame::KEEPALIVE, &[]).await?,
        }
    }
}

// ---- data frames ----

const DATA_META: usize = 13;
/// Bytes before the payload of every frame.
pub const FRAME_HEADER: usize = 5;
const FLAG_LZ4: u8 = 1;

#[derive(Debug, Clone, Copy)]
pub struct DataHeader {
    pub compressed: bool,
    pub offset: u64,
    /// Bytes of file content in this frame, after decompression.
    pub raw_len: usize,
    /// Bytes on the wire.
    pub wire_len: usize,
}

pub async fn write_data<W: AsyncWrite + Unpin>(
    w: &mut W,
    offset: u64,
    raw_len: usize,
    compressed: bool,
    body: &[u8],
) -> Result<(), TransferError> {
    let mut h = [0u8; 5 + DATA_META];
    h[0] = frame::DATA;
    h[1..5].copy_from_slice(&((DATA_META + body.len()) as u32).to_le_bytes());
    h[5] = if compressed { FLAG_LZ4 } else { 0 };
    h[6..14].copy_from_slice(&offset.to_le_bytes());
    h[14..18].copy_from_slice(&(raw_len as u32).to_le_bytes());
    let mut bufs = [IoSlice::new(&h), IoSlice::new(body)];
    let mut bufs = &mut bufs[..];
    // The timeout applies to each write, not to the frame, so slow links are fine.
    while !bufs.is_empty() {
        match timed(async { w.write_vectored(bufs).await.map_err(net) }).await? {
            0 => return Err(TransferError::NetworkError("connection closed".into())),
            n => IoSlice::advance_slices(&mut bufs, n),
        }
    }
    Ok(())
}

/// Read a data frame's metadata and body into `buf[..wire_len]`.
///
/// The frame must lie entirely within `allowed`; otherwise nothing is read or allocated.
pub async fn read_data<R: AsyncRead + Unpin>(
    r: &mut R,
    len: usize,
    allowed: FileRange,
    buf: &mut Vec<u8>,
) -> Result<DataHeader, TransferError> {
    if !(DATA_META..=DATA_META + MAX_CHUNK).contains(&len) {
        return Err(proto("invalid data frame length"));
    }
    let mut meta = [0u8; DATA_META];
    timed(async { r.read_exact(&mut meta).await.map_err(net) }).await?;
    let mut d = Decoder(&meta);
    let flags = d.u8()?;
    let offset = d.u64()?;
    let raw_len = u32::from_le_bytes(d.array()?) as usize;
    let wire_len = len - DATA_META;
    let compressed = flags == FLAG_LZ4;
    let consistent = if compressed { wire_len < raw_len } else { wire_len == raw_len };
    if flags & !FLAG_LZ4 != 0 || raw_len == 0 || raw_len > MAX_CHUNK || !consistent {
        return Err(proto("invalid data frame"));
    }
    if offset < allowed.start || offset.checked_add(raw_len as u64).is_none_or(|end| end > allowed.end) {
        return Err(proto("data outside the permitted range"));
    }
    if buf.len() < wire_len {
        buf.resize(wire_len, 0);
    }
    let mut filled = 0;
    while filled < wire_len {
        match timed(async { r.read(&mut buf[filled..wire_len]).await.map_err(net) }).await? {
            0 => return Err(TransferError::NetworkError("connection closed mid-frame".into())),
            n => filled += n,
        }
    }
    Ok(DataHeader { compressed, offset, raw_len, wire_len })
}

// ---- handshake ----

const HELLO_LEN: usize = 4 + 1 + 1 + NONCE_LEN;
/// The client's TLS certificate already authenticated it.
const METHOD_MTLS: u8 = 0;
const METHOD_TOKEN: u8 = 1;

const ROLE_CONTROL: u8 = 0;
const ROLE_DATA: u8 = 1;

/// What a stream is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Control,
    /// Carries data for the transfer with this id.
    Data([u8; 16]),
}

impl Role {
    fn parts(self) -> (u8, [u8; 16]) {
        match self {
            Role::Control => (ROLE_CONTROL, [0; 16]),
            Role::Data(id) => (ROLE_DATA, id),
        }
    }
}

/// Security properties of the underlying connection.
#[derive(Debug, Clone, Copy)]
pub struct Channel {
    pub binding: ChannelBinding,
    /// Both ends were verified with certificates.
    pub mutual_tls: bool,
}

impl Channel {
    fn is_tls(&self) -> bool {
        self.binding != [0; 32]
    }
}

fn hello(kind: u8, nonce: &[u8; NONCE_LEN]) -> [u8; HELLO_LEN] {
    let mut h = [0u8; HELLO_LEN];
    h[..4].copy_from_slice(&MAGIC);
    h[4] = VERSION;
    h[5] = kind;
    h[6..].copy_from_slice(nonce);
    h
}

fn parse_hello(h: &[u8; HELLO_LEN]) -> Result<(u8, [u8; NONCE_LEN]), TransferError> {
    if h[..4] != MAGIC {
        return Err(proto("peer does not speak the shift protocol"));
    }
    if h[4] != VERSION {
        return Err(proto(format!("peer speaks protocol version {}, this is version {VERSION}", h[4])));
    }
    Ok((h[5], h[6..].try_into().expect("fixed size")))
}

/// Over TLS, the binding is unique to the session and nobody else can choose it, so a proof needs no
/// further contribution from the server. The client then sends it right away, which saves a round
/// trip on every stream.
fn proof_nonce(channel: &Channel, server_nonce: [u8; NONCE_LEN]) -> [u8; NONCE_LEN] {
    if channel.is_tls() {
        [0; NONCE_LEN]
    } else {
        server_nonce
    }
}

/// Authenticate to the server and verify that it knows the token too. Returns the round-trip time.
pub async fn client_handshake<S: Stream + ?Sized>(
    s: &mut S,
    role: Role,
    key: Option<&AuthKey>,
    channel: &Channel,
) -> Result<Duration, TransferError> {
    let (role, id) = role.parts();
    let client_nonce = random_bytes()?;
    // Go without the token only when *we* verified the server's certificate against our CA.
    // Otherwise an impostor could simply claim that no token is needed.
    let method = if channel.mutual_tls { METHOD_MTLS } else { METHOD_TOKEN };
    let key = if channel.mutual_tls {
        None
    } else {
        let none = || TransferError::AuthFailed("no token for this server; run `shift login HOST`".into());
        Some(key.ok_or_else(none)?)
    };
    let no_nonce = proof_nonce(channel, [0; NONCE_LEN]);
    let transcript = |server_nonce| Transcript {
        role,
        transfer_id: &id,
        client_nonce: &client_nonce,
        server_nonce,
        binding: &channel.binding,
    };
    let proof = |server_nonce| {
        let mut msg = [0u8; PROOF_LEN + 16];
        if let Some(k) = key {
            msg[..PROOF_LEN].copy_from_slice(&k.prove(Side::Client, &transcript(server_nonce)));
        }
        msg[PROOF_LEN..].copy_from_slice(&id);
        msg
    };

    let start = std::time::Instant::now();
    let mut first = hello(role, &client_nonce).to_vec();
    if channel.is_tls() {
        first.extend_from_slice(&proof(&no_nonce));
    }
    s.write_all(&first).await.map_err(net)?;
    s.flush().await.map_err(net)?;
    let mut h = [0u8; HELLO_LEN];
    s.read_exact(&mut h).await.map_err(net)?;
    let rtt = start.elapsed();
    let (offered, server_nonce) = parse_hello(&h)?;
    if offered != method {
        return Err(TransferError::AuthFailed("server offered no acceptable authentication".into()));
    }
    let server_nonce = proof_nonce(channel, server_nonce);
    if !channel.is_tls() {
        s.write_all(&proof(&server_nonce)).await.map_err(net)?;
        s.flush().await.map_err(net)?;
    }
    let mut reply = [0u8; 1 + PROOF_LEN];
    s.read_exact(&mut reply).await.map_err(net)?;
    if reply[0] != 0 {
        return Err(TransferError::AuthFailed("the server rejected the token".into()));
    }
    let proof = reply[1..].try_into().expect("fixed size");
    if key.is_some_and(|k| !k.verify(Side::Server, &transcript(&server_nonce), &proof)) {
        return Err(TransferError::AuthFailed("the server could not prove that it knows the token".into()));
    }
    Ok(rtt)
}

/// Authenticate a client. Nothing it sends beforehand causes any allocation or file access.
pub async fn server_handshake<S: Stream + ?Sized>(
    s: &mut S,
    key: Option<&AuthKey>,
    channel: &Channel,
) -> Result<Role, TransferError> {
    let mut h = [0u8; HELLO_LEN];
    s.read_exact(&mut h).await.map_err(net)?;
    let server_nonce = random_bytes()?;
    let method = if channel.mutual_tls { METHOD_MTLS } else { METHOD_TOKEN };
    let parsed = parse_hello(&h);
    if h[..4] == MAGIC {
        // Reply even on a version mismatch, so the client can report it.
        s.write_all(&hello(method, &server_nonce)).await.map_err(net)?;
        s.flush().await.map_err(net)?;
    }
    let (role, client_nonce) = parsed?;
    let server_nonce = proof_nonce(channel, server_nonce);
    let mut msg = [0u8; PROOF_LEN + 16];
    s.read_exact(&mut msg).await.map_err(net)?;
    let proof: [u8; PROOF_LEN] = msg[..PROOF_LEN].try_into().expect("fixed size");
    let id: [u8; 16] = msg[PROOF_LEN..].try_into().expect("fixed size");
    let t = Transcript {
        role,
        transfer_id: &id,
        client_nonce: &client_nonce,
        server_nonce: &server_nonce,
        binding: &channel.binding,
    };
    let accepted = channel.mutual_tls || key.is_some_and(|k| k.verify(Side::Client, &t, &proof));
    let mut reply = [0u8; 1 + PROOF_LEN];
    if !accepted {
        reply[0] = 1;
    } else if let (false, Some(k)) = (channel.mutual_tls, key) {
        reply[1..].copy_from_slice(&k.prove(Side::Server, &t));
    }
    s.write_all(&reply).await.map_err(net)?;
    s.flush().await.map_err(net)?;
    if !accepted {
        return Err(TransferError::AuthFailed("wrong token".into()));
    }
    match role {
        ROLE_CONTROL => Ok(Role::Control),
        ROLE_DATA => Ok(Role::Data(id)),
        _ => Err(proto("unknown stream role")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: Channel = Channel { binding: [0; 32], mutual_tls: false };

    async fn handshake(
        client: Option<&str>,
        server: Option<&str>,
        cc: Channel,
        sc: Channel,
    ) -> (Result<Duration, TransferError>, Result<Role, TransferError>) {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let (ck, sk) = (client.map(AuthKey::new), server.map(AuthKey::new));
        tokio::join!(
            async {
                let r = client_handshake(&mut a, Role::Data([7; 16]), ck.as_ref(), &cc).await;
                drop(a);
                r
            },
            async {
                let r = server_handshake(&mut b, sk.as_ref(), &sc).await;
                drop(b);
                r
            }
        )
    }

    #[tokio::test]
    async fn handshake_accepts_only_matching_tokens() {
        let (c, s) = handshake(Some("t"), Some("t"), PLAIN, PLAIN).await;
        assert!(c.is_ok());
        assert_eq!(s.unwrap(), Role::Data([7; 16]));
        let (c, s) = handshake(Some("x"), Some("t"), PLAIN, PLAIN).await;
        assert!(matches!(c, Err(TransferError::AuthFailed(_))));
        assert!(matches!(s, Err(TransferError::AuthFailed(_))));
        let (c, s) = handshake(None, Some("t"), PLAIN, PLAIN).await;
        assert!(c.is_err() && s.is_err());
        let (c, s) = handshake(Some("t"), None, PLAIN, PLAIN).await;
        assert!(c.is_err() && s.is_err(), "a server without a key must accept nobody");
    }

    #[tokio::test]
    async fn handshake_is_bound_to_the_channel() {
        let relayed = Channel { binding: [1; 32], ..PLAIN };
        let (c, s) = handshake(Some("t"), Some("t"), PLAIN, relayed).await;
        assert!(c.is_err() && s.is_err());
    }

    /// Without TLS nothing but the server's nonce makes a handshake unique.
    #[tokio::test]
    async fn recorded_plaintext_handshakes_cannot_be_replayed() {
        let key = AuthKey::new("t");
        let (mut a, mut b) = tokio::io::duplex(1024);
        let (mut tap_client, mut tap_server) = tokio::io::duplex(1024);
        let recorded = async {
            // Relay the three messages of the handshake, keeping what the client sends.
            let mut sent = vec![0u8; HELLO_LEN + PROOF_LEN + 16];
            let mut buf = [0u8; HELLO_LEN];
            b.read_exact(&mut sent[..HELLO_LEN]).await.unwrap();
            tap_client.write_all(&sent[..HELLO_LEN]).await.unwrap();
            tap_client.read_exact(&mut buf).await.unwrap();
            b.write_all(&buf).await.unwrap();
            b.read_exact(&mut sent[HELLO_LEN..]).await.unwrap();
            tap_client.write_all(&sent[HELLO_LEN..]).await.unwrap();
            let mut reply = [0u8; 1 + PROOF_LEN];
            tap_client.read_exact(&mut reply).await.unwrap();
            b.write_all(&reply).await.unwrap();
            sent
        };
        let (sent, client, server) = tokio::join!(
            recorded,
            client_handshake(&mut a, Role::Control, Some(&key), &PLAIN),
            server_handshake(&mut tap_server, Some(&key), &PLAIN)
        );
        assert!(client.is_ok() && server.is_ok());
        let (mut a, mut b) = tokio::io::duplex(1024);
        a.write_all(&sent).await.unwrap();
        assert!(matches!(server_handshake(&mut b, Some(&key), &PLAIN).await, Err(TransferError::AuthFailed(_))));
    }

    #[tokio::test]
    async fn client_does_not_let_server_waive_auth() {
        let mtls = Channel { mutual_tls: true, ..PLAIN };
        assert!(handshake(None, None, mtls, mtls).await.0.is_ok());
        assert!(handshake(Some("t"), None, PLAIN, mtls).await.0.is_err());
    }

    #[tokio::test]
    async fn oversized_lengths_are_rejected_without_allocating() {
        let mut empty = tokio::io::empty();
        assert!(matches!(read_payload(&mut empty, u32::MAX as usize).await, Err(TransferError::ProtocolError(_))));
        let mut buf = Vec::new();
        let all = FileRange::new(0, u64::MAX);
        assert!(matches!(
            read_data(&mut empty, u32::MAX as usize, all, &mut buf).await,
            Err(TransferError::ProtocolError(_))
        ));
        assert_eq!(buf.capacity(), 0);
    }

    #[tokio::test]
    async fn data_frames_are_confined_to_the_permitted_range() {
        for (offset, ok) in [(10, true), (9, false), (17, false), (u64::MAX, false)] {
            let mut wire = Vec::new();
            write_data(&mut wire, offset, 4, false, b"abcd").await.unwrap();
            let mut r = &wire[..];
            let (ty, len) = read_header(&mut r).await.unwrap().unwrap();
            assert_eq!(ty, frame::DATA);
            let mut buf = Vec::new();
            let got = read_data(&mut r, len, FileRange::new(10, 20), &mut buf).await;
            assert_eq!(got.is_ok(), ok, "offset {offset}");
        }
        // raw_len that disagrees with an uncompressed body
        let mut wire = Vec::new();
        write_data(&mut wire, 0, 5, false, b"abcd").await.unwrap();
        let mut r = &wire[5..];
        assert!(read_data(&mut r, wire.len() - 5, FileRange::new(0, 20), &mut Vec::new()).await.is_err());
    }

    #[test]
    fn range_lists_must_be_ordered_and_in_bounds() {
        let enc = |v: &[(u64, u64)]| {
            encode_ranges(&v.iter().map(|&(a, b)| (FileRange::new(a, b), [0; 32])).collect::<Vec<_>>())
        };
        assert_eq!(decode_ranges(&enc(&[(0, 5), (5, 9)]), 9).unwrap().len(), 2);
        for bad in [&[(0, 5), (4, 9)][..], &[(5, 9), (0, 5)], &[(0, 10)], &[(3, 3)]] {
            assert!(decode_ranges(&enc(bad), 9).is_err(), "{bad:?}");
        }
        assert!(decode_ranges(&enc(&[(0, 5)])[1..], 9).is_err());
        let max: Vec<_> = (0..crate::base::MAX_RANGES as u64).map(|i| (i, i + 1)).collect();
        assert!(enc(&max).len() <= MAX_CONTROL_FRAME);
    }
}
