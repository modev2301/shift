//! Hostile clients, hostile servers and misconfiguration.

mod common;

use common::*;
use shift::auth::{AuthKey, DEFAULT_AUTH_TOKEN};
use shift::transfer::framing::*;
use shift::transport::Connector;
use shift::{Client, ConnectOptions, PushOptions, Server, ServerOptions, ServerTrust, TransferError, TransferOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CHECK: PushOptions = PushOptions { skip_unchanged: true, known_hash: None };

async fn control(s: &TestServer) -> BoxStream {
    Connector::new("127.0.0.1", s.port, &connect_options(None, true))
        .await
        .unwrap()
        .open(Role::Control)
        .await
        .unwrap()
        .0
}

fn push_msg(path: &str, size: u64) -> Vec<u8> {
    Encoder::default().str(path).u64(size).u8(0).raw(&[0; 32]).0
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
        for trust in [None, Some(ServerTrust::Insecure)] {
            for force_tcp in [true, false] {
                let opts = ConnectOptions {
                    token: token.map(String::from),
                    trust: trust.clone(),
                    force_tcp,
                    ..Default::default()
                };
                let c = Connector::new("127.0.0.1", s.port, &opts).await.unwrap();
                for role in [Role::Control, Role::Data(id)] {
                    let r = c.open(role).await.map(|_| ());
                    assert!(matches!(r, Err(TransferError::AuthFailed(_))), "{token:?} {role:?}: {r:?}");
                }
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
            (frame::PULL, Encoder::default().str("secret").u8(0).0),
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
        client(s.port, None, true, TransferOptions::default()).await.map(|_| ()),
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
        // push without and with the hash check, pull, manifest
        for flags in [0, 1] {
            let msg = Encoder::default().str(p).u64(6).u8(flags).raw(&hash).0;
            write_frame(&mut c, frame::PUSH, &msg).await.unwrap();
            assert_refused(&s, &mut c, &format!("push {p:?}")).await;
        }
        write_frame(&mut c, frame::PULL, &Encoder::default().str(p).u8(0).0).await.unwrap();
        assert_refused(&s, &mut c, &format!("pull {p:?}")).await;
        write_frame(&mut c, frame::MANIFEST, &Encoder::default().str(p).u64(6).raw(&hash).0).await.unwrap();
        assert_refused(&s, &mut c, &format!("manifest {p:?}")).await;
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
    for ty in [frame::PUSH, frame::PULL, frame::MANIFEST, frame::DATA, 255] {
        let mut c = control(&s).await;
        c.write_all(&header(ty, u32::MAX)).await.unwrap();
        assert_refused(&s, &mut c, &format!("frame {ty}")).await;
    }
    // Inner lengths larger than the message.
    for (ty, msg) in [
        (frame::PUSH, vec![0xff, 0xff, b'a']),
        (frame::PULL, vec![0xff, 0xff]),
        (frame::MANIFEST, vec![5, 0, b'a']),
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
    let conn = Connector::new("127.0.0.1", s.port, &connect_options(None, true)).await.unwrap();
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
    for force_tcp in [true, false] {
        for bad in [ServerTrust::Pinned([0; 32]), ServerTrust::MutualTls(certs.path().into())] {
            let r = client(s.port, Some(bad.clone()), force_tcp, TransferOptions::default()).await.map(|_| ());
            assert!(matches!(r, Err(TransferError::Tls(_))), "{bad:?}: {r:?}");
        }
        client(s.port, Some(ServerTrust::Insecure), force_tcp, TransferOptions::default()).await.unwrap();
    }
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
    let attempts = [None, Some(ServerTrust::Insecure), Some(ServerTrust::MutualTls(other.path().into()))];
    for force_tcp in [true, false] {
        for trust in &attempts {
            let r = client(s.port, trust.clone(), force_tcp, TransferOptions::default()).await;
            assert!(r.is_err(), "{trust:?} must be refused");
        }
        let trust = Some(ServerTrust::MutualTls(good.path().into()));
        client(s.port, trust, force_tcp, TransferOptions::default()).await.unwrap();
    }
    // Right CA, but the certificate is for another host.
    let s = TestServer::start(|o| o.tls_dir = Some(wrong_name.path().into()));
    let trust = Some(ServerTrust::MutualTls(wrong_name.path().into()));
    for force_tcp in [true, false] {
        assert!(client(s.port, trust.clone(), force_tcp, TransferOptions::default()).await.is_err());
    }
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
    let r = Client::connect("127.0.0.1", 1, &connect_options(trust, true), Default::default()).await;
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
