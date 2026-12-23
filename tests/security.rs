//! Hostile clients, hostile servers and misconfiguration.

mod common;

use common::*;
use shift::auth::{AuthKey, DEFAULT_AUTH_TOKEN};
use shift::transfer::framing::*;
use shift::transport::Connector;
use shift::{Client, ConnectOptions, PushOptions, Server, ServerOptions, ServerTrust, TransferError, TransferOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CHECK: PushOptions = PushOptions { skip_unchanged: true, always_compare_content: false, known_hash: None };

async fn control(s: &TestServer) -> BoxStream {
    Connector::new("127.0.0.1", s.port, &connect_options(None)).await.unwrap().open(Role::Control).await.unwrap().0
}

fn push_msg(path: &str, size: u64) -> Vec<u8> {
    Encoder::default().str(path).u64(size).u8(0).raw(&[0; 32]).u64(0).u16(0).0
}

fn put_msg(path: &str, data: &[u8], hash: &[u8; 32]) -> Vec<u8> {
    Encoder::default().u8(0).str(path).raw(hash).u64(0).u16(0).raw(data).0
}

async fn start_push(s: &mut BoxStream, path: &str, size: u64) -> [u8; 16] {
    write_frame(s, frame::PUSH, &push_msg(path, size)).await.unwrap();
    let (ty, p) = read_reply(s).await.unwrap();
    assert_eq!(ty, frame::PUSH_READY);
    p[..16].try_into().unwrap()
}

/// The server must refuse the last message with an error, and stay alive.
async fn assert_refused(s: &TestServer, stream: &mut BoxStream, what: &str) {
    match read_reply(stream).await {
        Err(TransferError::RemoteError(_)) => {}
        other => panic!("{what}: expected a refusal, got {other:?}"),
    }
    control(s).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_or_missing_token_is_rejected_for_every_stream_kind() {
    let s = TestServer::start(|_| {});
    let id = start_push(&mut control(&s).await, "victim", 4).await;
    for token in [None, Some(""), Some("wrong"), Some(DEFAULT_AUTH_TOKEN)] {
        for trust in [None, Some(ServerTrust::Token)] {
            let opts = ConnectOptions { token: token.map(String::from), trust: trust.clone(), ..Default::default() };
            let c = Connector::new("127.0.0.1", s.port, &opts).await.unwrap();
            for role in [Role::Control, Role::Data(id)] {
                let r = c.open(role).await.map(|_| ());
                assert!(matches!(r, Err(TransferError::AuthFailed(_))), "{token:?} {role:?}: {r:?}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_without_handshake_get_nothing() {
    let s = TestServer::start(|_| {});
    std::fs::create_dir_all(s.root()).unwrap();
    write(&s.root(), "secret", b"top secret");
    let key = AuthKey::new("wrong");
    // Skip the handshake entirely, or ignore its failure and carry on.
    for handshake in [false, true] {
        for (ty, msg) in [
            (frame::PUSH, push_msg("x", 1)),
            (frame::LIST, Encoder::default().str("").u8(1).0),
            (frame::GET, Encoder::default().str("secret").0),
            (frame::PUT, put_msg("x", b"", blake3::hash(b"").as_bytes())),
            (frame::PULL, Encoder::default().str("secret").u8(0).u64(0).raw(&[0; 32]).0),
            (frame::MANIFEST, Encoder::default().str("secret").u64(10).raw(blake3::hash(b"top secret").as_bytes()).0),
        ] {
            let mut t = TcpStream::connect(("127.0.0.1", s.port)).await.unwrap();
            if handshake {
                let plain = Channel { binding: [0; 32], mutual_tls: false };
                client_handshake(&mut t, Role::Control, Some(&key), &plain).await.unwrap_err();
            }
            let _ = write_frame(&mut t, ty, &msg).await;
            let _ = t.write_all(&[0; 64]).await;
            let mut got = Vec::new();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), t.read_to_end(&mut got)).await.unwrap();
            assert!(got.is_empty(), "frame {ty}: {got:?}");
        }
    }
    assert_eq!(listing(&s.root()), ["secret"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn client_rejects_a_server_that_does_not_know_the_token() {
    let s = TestServer::start(|o| o.auth_token = "some other sufficiently long token".into());
    assert!(matches!(
        client(s.port, None, TransferOptions::default()).await.map(|_| ()),
        Err(TransferError::AuthFailed(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn path_traversal_is_rejected_everywhere() {
    let s = TestServer::start(|_| {});
    let root = s.root();
    std::fs::create_dir_all(&root).unwrap();
    let outside = write(s.dir.path(), "outside/secret", b"secret");
    let mut paths = vec![
        "../outside/secret".to_string(),
        "a/../../outside/secret".into(),
        outside.display().to_string(),
        "/etc/passwd".into(),
        "nul\0byte".into(),
        "".into(),
        "..".into(),
    ];
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(s.dir.path().join("outside"), root.join("link")).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("filelink")).unwrap();
        std::os::unix::fs::symlink(s.dir.path().join("outside/new"), root.join("dangling")).unwrap();
        paths.extend(["link/secret".into(), "link/new".into(), "filelink".into(), "dangling".into()]);
    }
    #[cfg(windows)]
    paths.extend([r"..\outside\secret".into(), r"a\..\..\outside\secret".into(), "C:secret".into(), r"\secret".into()]);
    let before = listing(s.dir.path());
    let hash = *blake3::hash(b"secret").as_bytes();
    let mut c = control(&s).await;
    for p in &paths {
        // push without and with each kind of comparison, and everything else that takes a path
        for flags in [0, 1, 2, 6, 8] {
            let msg = Encoder::default().str(p).u64(6).u8(flags).raw(&hash).u64(0).u16(0).0;
            write_frame(&mut c, frame::PUSH, &msg).await.unwrap();
            assert_refused(&s, &mut c, &format!("push {p:?}")).await;
        }
        write_frame(&mut c, frame::PULL, &Encoder::default().str(p).u8(0).u64(0).u64(0).raw(&[0; 32]).0).await.unwrap();
        assert_refused(&s, &mut c, &format!("pull {p:?}")).await;
        write_frame(&mut c, frame::GET, &Encoder::default().u8(0).str(p).0).await.unwrap();
        assert_refused(&s, &mut c, &format!("get {p:?}")).await;
        write_frame(&mut c, frame::PUT, &put_msg(p, b"secret", &hash)).await.unwrap();
        assert_refused(&s, &mut c, &format!("put {p:?}")).await;
        if !p.is_empty() {
            write_frame(&mut c, frame::LIST, &Encoder::default().str(p).u8(1).0).await.unwrap();
            assert_refused(&s, &mut c, &format!("list {p:?}")).await;
        }
        write_frame(&mut c, frame::MANIFEST, &Encoder::default().str(p).u64(6).raw(&hash).0).await.unwrap();
        assert_refused(&s, &mut c, &format!("manifest {p:?}")).await;
        write_frame(&mut c, frame::QUICK_CHECK, &Encoder::default().str(p).u64(6).u64(1).0).await.unwrap();
        assert_refused(&s, &mut c, &format!("quick check {p:?}")).await;
    }
    assert_eq!(listing(s.dir.path()), before, "nothing may be created");
    assert_eq!(std::fs::read(outside).unwrap(), b"secret");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn symlinked_partial_file_is_not_followed() {
    let s = TestServer::start(|_| {});
    std::fs::create_dir_all(s.root()).unwrap();
    let target = write(s.dir.path(), "target", b"precious");
    std::os::unix::fs::symlink(&target, s.root().join("f.shift.part")).unwrap();
    let mut c = control(&s).await;
    write_frame(&mut c, frame::PUSH, &push_msg("f", 1)).await.unwrap();
    assert_refused(&s, &mut c, "symlinked part").await;
    assert_eq!(std::fs::read(target).unwrap(), b"precious");
}

#[tokio::test(flavor = "multi_thread")]
async fn hostile_lengths_are_rejected() {
    let s = TestServer::start(|_| {});
    let header = |ty: u8, len: u32| {
        let mut h = vec![ty];
        h.extend_from_slice(&len.to_le_bytes());
        h
    };
    // Announcing a huge message must fail at once, not wait for (or allocate) the payload.
    for ty in [
        frame::PUSH,
        frame::PULL,
        frame::MANIFEST,
        frame::LIST,
        frame::PUT,
        frame::GET,
        frame::QUICK_CHECK,
        frame::DATA,
        255,
    ] {
        let mut c = control(&s).await;
        c.write_all(&header(ty, u32::MAX)).await.unwrap();
        assert_refused(&s, &mut c, &format!("frame {ty}")).await;
    }
    // Inner lengths larger than the message.
    for (ty, msg) in [
        (frame::PUSH, vec![0xff, 0xff, b'a']),
        (frame::PULL, vec![0xff, 0xff]),
        (frame::MANIFEST, vec![5, 0, b'a']),
        (frame::QUICK_CHECK, vec![5, 0, b'a']),
        (frame::PUT, vec![0, 1, 0, b'a', 1]),
        (frame::GET, vec![]),
        (frame::PUSH, push_msg("x", u64::MAX)),
    ] {
        let mut c = control(&s).await;
        write_frame(&mut c, ty, &msg).await.unwrap();
        assert_refused(&s, &mut c, &format!("malformed {ty}")).await;
    }
    // During a push: too much data, too many or bogus ranges.
    for (ty, len) in [(frame::DATA, u32::MAX), (frame::VERIFY, u32::MAX), (frame::FINISH, 1 << 21)] {
        let mut c = control(&s).await;
        start_push(&mut c, &format!("f{ty}"), 10).await;
        c.write_all(&header(ty, len)).await.unwrap();
        assert_refused(&s, &mut c, &format!("frame {ty} in push")).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn data_cannot_exceed_the_announced_file() {
    let s = TestServer::start(|_| {});
    for (offset, body) in [(0u64, &[1u8; 11][..]), (10, &[1]), (5, &[1; 6]), (u64::MAX, &[1])] {
        let mut c = control(&s).await;
        start_push(&mut c, "f", 10).await;
        write_data(&mut c, offset, body.len(), false, body).await.unwrap();
        assert_refused(&s, &mut c, &format!("offset {offset} len {}", body.len())).await;
        assert_eq!(std::fs::metadata(s.root().join("f.shift.part")).unwrap().len(), 10);
        drop(c);
        // The destination is reserved until the server has noticed the disconnect.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(!s.root().join("f").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn decompression_bomb_is_rejected() {
    let s = TestServer::start(|_| {});
    let bomb = shift::compression::compress(&vec![0u8; 256 * MIB]).unwrap();
    assert!(bomb.len() < 2 * MIB);
    let mut c = control(&s).await;
    start_push(&mut c, "f", 1 << 30).await;
    write_data(&mut c, 0, 8 * MIB, true, &bomb).await.unwrap();
    assert_refused(&s, &mut c, "bomb").await;
    // Garbage instead of LZ4.
    let mut c = control(&s).await;
    start_push(&mut c, "g", 1 << 30).await;
    write_data(&mut c, 0, 4096, true, &noise(1000, 1)).await.unwrap();
    assert_refused(&s, &mut c, "garbage").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_content_is_never_published_and_late_writes_are_refused() {
    let s = TestServer::start(|_| {});
    let conn = Connector::new("127.0.0.1", s.port, &connect_options(None)).await.unwrap();
    let mut c = control(&s).await;
    let id = start_push(&mut c, "f", 4).await;
    let (mut d, _) = conn.open(Role::Data(id)).await.unwrap();
    write_data(&mut d, 0, 4, false, b"evil").await.unwrap();
    write_frame(&mut d, frame::END, &[]).await.unwrap();
    assert_eq!(read_reply(&mut d).await.unwrap().0, frame::END);
    write_frame(&mut c, frame::FINISH, blake3::hash(b"good").as_bytes()).await.unwrap();
    assert_eq!(read_reply(&mut c).await.unwrap().0, frame::HASH_MISMATCH);
    assert!(!s.root().join("f").exists());
    // The id is dead now, and unknown ids never worked.
    for id in [id, [9; 16]] {
        let (mut d, _) = conn.open(Role::Data(id)).await.unwrap();
        assert_refused(&s, &mut d, "stale transfer id").await;
    }
    // The session itself goes on.
    start_push(&mut c, "f", 4).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_pushes_cannot_write_the_same_file_at_once() {
    let s = TestServer::start(|_| {});
    let (mut a, mut b) = (control(&s).await, control(&s).await);
    start_push(&mut a, "f", 1).await;
    write_frame(&mut b, frame::PUSH, &push_msg("./f", 1)).await.unwrap();
    assert_refused(&s, &mut b, "second push").await;
    start_push(&mut b, "g", 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn server_certificate_is_verified() {
    let s = TestServer::start(|_| {});
    let certs = tempfile::tempdir().unwrap();
    shift::tls::keygen(certs.path(), &[], false).unwrap();
    for bad in [ServerTrust::Pinned([0; 32]), ServerTrust::MutualTls(certs.path().into())] {
        let r = client(s.port, Some(bad.clone()), TransferOptions::default()).await.map(|_| ());
        assert!(matches!(r, Err(TransferError::Tls(_))), "{bad:?}: {r:?}");
    }
    client(s.port, Some(ServerTrust::Token), TransferOptions::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn mutual_tls_server_accepts_only_its_own_clients() {
    let (good, other, wrong_name) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    shift::tls::keygen(good.path(), &[], false).unwrap();
    shift::tls::keygen(other.path(), &[], false).unwrap();
    shift::tls::keygen(wrong_name.path(), &["elsewhere.example".into()], false).unwrap();
    // The token is configured too, to show that it is no way around the certificate.
    let s = TestServer::start(|o| o.tls_dir = Some(good.path().into()));
    let attempts = [None, Some(ServerTrust::Token), Some(ServerTrust::MutualTls(other.path().into()))];
    for trust in &attempts {
        let r = client(s.port, trust.clone(), TransferOptions::default()).await;
        assert!(r.is_err(), "{trust:?} must be refused");
    }
    let trust = Some(ServerTrust::MutualTls(good.path().into()));
    client(s.port, trust, TransferOptions::default()).await.unwrap();
    // Right CA, but the certificate is for another host.
    let s = TestServer::start(|o| o.tls_dir = Some(wrong_name.path().into()));
    let trust = Some(ServerTrust::MutualTls(wrong_name.path().into()));
    assert!(client(s.port, trust.clone(), TransferOptions::default()).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn insecure_misconfiguration_refuses_to_start() {
    let d = tempfile::tempdir().unwrap();
    let opts = |token: &str| {
        let mut o = ServerOptions::new(d.path().join("root"), token, d.path().join("state"));
        o.listen = "127.0.0.1:0".parse().unwrap();
        o
    };
    assert!(Server::bind(opts("")).is_err());
    assert!(Server::bind(opts(DEFAULT_AUTH_TOKEN)).is_err());
    let mut o = opts(DEFAULT_AUTH_TOKEN);
    o.allow_default_token = true;
    assert!(Server::bind(o).is_ok());
    // A bad certificate directory is an error, never a downgrade.
    let mut o = opts(TOKEN);
    o.tls_dir = Some(d.path().join("missing"));
    assert!(matches!(Server::bind(o).map(|_| ()), Err(TransferError::Tls(_))));
    let trust = Some(ServerTrust::MutualTls(d.path().join("missing")));
    let r = Client::connect("127.0.0.1", 1, &connect_options(trust), Default::default()).await;
    assert!(matches!(r.map(|_| ()), Err(TransferError::Tls(_))));
}

#[tokio::test(flavor = "multi_thread")]
async fn unauthenticated_connections_do_not_block_clients() {
    let s = TestServer::start(|_| {});
    let mut idle = Vec::new();
    for _ in 0..100 {
        idle.push(TcpStream::connect(("127.0.0.1", s.port)).await.unwrap());
    }
    let local = tempfile::tempdir().unwrap();
    s.client().await.push(&write(local.path(), "f", b"x"), "f", CHECK).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn access_can_be_limited_to_one_direction() {
    let local = tempfile::tempdir().unwrap();
    let src = write(local.path(), "f", b"data");
    let dst = local.path().join("g");
    for (read, write_ok) in [(true, false), (false, true)] {
        let s = TestServer::start(|o| o.access = shift::Access { read, write: write_ok });
        write(&s.root(), "old", b"old");
        let mut c = s.client().await;
        assert_eq!(c.push(&src, "new", CHECK).await.is_ok(), write_ok);
        assert_eq!(s.root().join("new").exists(), write_ok);
        assert_eq!(c.pull("old", &dst).await.is_ok(), read);
        let mut raw = control(&s).await;
        write_frame(&mut raw, frame::PUT, &put_msg("put", b"x", blake3::hash(b"x").as_bytes())).await.unwrap();
        assert_eq!(read_reply(&mut raw).await.is_ok(), write_ok);
        write_frame(&mut raw, frame::GET, &Encoder::default().u8(0).str("old").0).await.unwrap();
        assert_eq!(read_reply(&mut raw).await.is_ok(), read);
        assert_eq!(c.list("", true).await.is_ok(), read);
        let _ = std::fs::remove_file(&dst);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_files_obey_the_same_rules() {
    let s = TestServer::start(|o| {
        o.max_file_size = Some(10);
        o.allowed_extensions = Some(vec!["txt".into()]);
    });
    let mut c = control(&s).await;
    let hash = |d: &[u8]| *blake3::hash(d).as_bytes();
    for (name, data, h) in [
        ("damaged.txt", &b"data"[..], hash(b"other")),
        ("big.txt", b"0123456789a", hash(b"0123456789a")),
        ("a.exe", b"x", hash(b"x")),
    ] {
        write_frame(&mut c, frame::PUT, &put_msg(name, data, &h)).await.unwrap();
        assert_refused(&s, &mut c, name).await;
        assert!(!s.root().join(name).exists(), "{name}");
    }
    // While another transfer is writing the same file.
    let mut other = control(&s).await;
    start_push(&mut other, "busy.txt", 1).await;
    write_frame(&mut c, frame::PUT, &put_msg("busy.txt", b"x", &hash(b"x"))).await.unwrap();
    assert_refused(&s, &mut c, "busy").await;
    // The session has stayed usable throughout.
    write_frame(&mut c, frame::PUT, &put_msg("ok.txt", b"x", &hash(b"x"))).await.unwrap();
    assert_eq!(read_reply(&mut c).await.unwrap().0, frame::PUT_OK);
    assert_eq!(std::fs::read(s.root().join("ok.txt")).unwrap(), b"x");
}

/// An attacker in the middle that terminates TLS and passes everything on, down to the handshake.
#[tokio::test(flavor = "multi_thread")]
async fn interception_is_detected_without_any_certificate_check() {
    let s = TestServer::start(|_| {});
    let state = tempfile::tempdir().unwrap();
    let (tls, _) = shift::tls::self_signed_server_config(state.path()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = s.port;
    let relayed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = relayed.clone();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let Ok(mut victim) = tokio_rustls::TlsAcceptor::from(tls.clone()).accept(tcp).await else { continue };
            let config = shift::tls::client_config(&ServerTrust::Token).unwrap();
            let tcp = TcpStream::connect(("127.0.0.1", target)).await.unwrap();
            let name = "x".try_into().unwrap();
            let mut server = tokio_rustls::TlsConnector::from(config).connect(name, tcp).await.unwrap();
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _ = tokio::io::copy_bidirectional(&mut victim, &mut server).await;
        }
    });
    let trust = Some(ServerTrust::Token);
    client(s.port, trust.clone(), TransferOptions::default()).await.expect("works without the attacker");
    let r = client(port, trust, TransferOptions::default()).await.map(|_| ());
    assert!(matches!(r, Err(TransferError::AuthFailed(_))), "{r:?}");
    assert_eq!(relayed.load(std::sync::atomic::Ordering::Relaxed), 1, "the attack was carried out");
}

#[tokio::test(flavor = "multi_thread")]
async fn plaintext_is_refused_by_default() {
    let s = TestServer::start(|o| o.allow_plaintext = false);
    assert!(client(s.port, None, TransferOptions::default()).await.is_err());
    let connect = ConnectOptions { token: Some(TOKEN.into()), ..Default::default() };
    let c = Client::connect("127.0.0.1", s.port, &connect, TransferOptions::default()).await.unwrap();
    assert_eq!(c.transport_name(), "tcp+tls", "encrypted unless asked otherwise");
}

#[tokio::test(flavor = "multi_thread")]
async fn bogus_ranges_and_copies_are_rejected() {
    let s = TestServer::start(|_| {});
    let size = 20 * MIB as u64;
    let old = noise(2 * MIB, 1);
    let ranges = |r: &[(u64, u64)]| r.iter().fold(Encoder::default(), |e, r| e.u64(r.0).u64(r.1).raw(&[0; 32])).0;
    let copy = |c: &[u64]| c.iter().fold(Encoder::default(), |e, v| e.u64(*v)).0;
    for (signed, ty, msg) in [
        // Not the ranges a file of this size is divided into.
        (true, frame::VERIFY, ranges(&[(1, 2)])),
        (true, frame::VERIFY, ranges(&[(0, size)])),
        (true, frame::VERIFY, ranges(&[(8 * MIB as u64, 8 * MIB as u64 + 1)])),
        // Overlapping, beyond either file, truncated, or without an older version to copy from.
        (true, frame::COPY, copy(&[0, 0, 10, 5, 0, 10])),
        (true, frame::COPY, copy(&[0, old.len() as u64, 1])),
        (true, frame::COPY, copy(&[size, 0, 1])),
        (true, frame::COPY, copy(&[0, 0, u64::MAX])),
        (true, frame::COPY, copy(&[0, 0])),
        (false, frame::COPY, copy(&[0, 0, 1])),
    ] {
        write(&s.root(), "f", &old);
        let mut c = control(&s).await;
        let flags = if signed { 8 } else { 0 };
        let push = Encoder::default().str("f").u64(size).u8(flags).raw(&[0; 32]).u64(0).u16(0).0;
        write_frame(&mut c, frame::PUSH, &push).await.unwrap();
        assert_eq!(read_reply(&mut c).await.unwrap().0, frame::PUSH_READY);
        if signed {
            assert_eq!(read_reply(&mut c).await.unwrap().0, frame::SIGNATURE);
        }
        write_frame(&mut c, ty, &msg).await.unwrap();
        assert_refused(&s, &mut c, &format!("{ty} {msg:?}")).await;
        drop(c);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(std::fs::read(s.root().join("f")).unwrap() == old);
}

#[tokio::test(flavor = "multi_thread")]
async fn batches_are_answered_in_order_and_bounded() {
    let s = TestServer::start(|_| {});
    let mut c = control(&s).await;
    let put = |name: &str, more: u8| {
        let mut m = put_msg(name, b"x", blake3::hash(b"x").as_bytes());
        m[0] = more;
        m
    };
    for (name, more) in [("a", 1), ("../b", 1), ("c", 1), ("c", 1), ("d", 0)] {
        write_frame(&mut c, frame::PUT, &put(name, more)).await.unwrap();
    }
    let mut ok = Vec::new();
    for _ in 0..5 {
        ok.push(read_reply(&mut c).await.is_ok());
    }
    assert_eq!(ok, [true, false, true, false, true], "a file cannot be in a batch twice");
    assert_eq!(listing(&s.root()), ["a", "c", "d"]);
    // A batch that never ends is answered all the same, before it takes up much memory.
    for i in 0..64 {
        write_frame(&mut c, frame::GET, &Encoder::default().u8(1).str(if i % 2 == 0 { "a" } else { "no" }).0)
            .await
            .unwrap();
    }
    for i in 0..64 {
        assert_eq!(read_reply(&mut c).await.is_ok(), i % 2 == 0);
    }
    // Any other request ends a batch.
    write_frame(&mut c, frame::PUT, &put("e", 1)).await.unwrap();
    write_frame(&mut c, frame::QUICK_CHECK, &Encoder::default().str("e").u64(1).u64(0).0).await.unwrap();
    assert_eq!(read_reply(&mut c).await.unwrap().0, frame::PUT_OK);
    assert_eq!(read_reply(&mut c).await.unwrap(), (frame::QUICK_CHECK_RESULT, vec![2]));
    write_frame(&mut c, frame::PUT, &put("g", 1)).await.unwrap();
    write_frame(&mut c, frame::GET, &Encoder::default().u8(0).str("a").0).await.unwrap();
    assert_refused(&s, &mut c, "mixed").await;
}

/// Ranges are verified as soon as they arrive. Data written after that must not slip through.
#[tokio::test(flavor = "multi_thread")]
async fn rewriting_verified_data_is_noticed() {
    let s = TestServer::start(|_| {});
    for size in [MIB, 10 * MIB] {
        let data = noise(size, 1);
        let mut c = control(&s).await;
        start_push(&mut c, "f", size as u64).await;
        for (i, chunk) in data.chunks(MIB).enumerate() {
            write_data(&mut c, (i * MIB) as u64, chunk.len(), false, chunk).await.unwrap();
        }
        write_data(&mut c, 5, 1, false, &[data[5] ^ 1]).await.unwrap();
        write_frame(&mut c, frame::FINISH, blake3::hash(&data).as_bytes()).await.unwrap();
        assert_eq!(read_reply(&mut c).await.unwrap().0, frame::HASH_MISMATCH);
        assert!(!s.root().join("f").exists());
    }
}

/// A server that accepts files only must not answer questions about those it has.
#[tokio::test(flavor = "multi_thread")]
async fn write_only_servers_reveal_nothing_by_comparing() {
    let s = TestServer::start(|o| o.access.read = false);
    let size = 2 * MIB as u64;
    write(&s.root(), "f", &noise(size as usize, 1));
    let mut c = control(&s).await;
    write_frame(&mut c, frame::QUICK_CHECK, &Encoder::default().str("f").u64(size).u64(1).0).await.unwrap();
    assert_eq!(read_reply(&mut c).await.unwrap(), (frame::QUICK_CHECK_RESULT, vec![0]));
    let push = Encoder::default().str("f").u64(size).u8(2 | 8).raw(&[0; 32]).u64(1).u16(0).0;
    write_frame(&mut c, frame::PUSH, &push).await.unwrap();
    let (ty, p) = read_reply(&mut c).await.unwrap();
    assert_eq!((ty, &p[16..]), (frame::PUSH_READY, &[0; 9][..]), "no signature, and no size of the old version");
}
