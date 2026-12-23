//! Transfers against an in-process server.

mod common;

use common::*;
use shift::{PushOptions, ServerTrust, TransferError, TransferOptions, TransferStatus};

const CHECK: PushOptions = PushOptions { skip_unchanged: true, known_hash: None };
const FORCE: PushOptions = PushOptions { skip_unchanged: false, known_hash: None };

/// Push and pull files of awkward sizes over one connection.
async fn roundtrip(server: &TestServer, trust: Option<ServerTrust>, force_tcp: bool, compress: bool, name: &str) {
    let opts = TransferOptions { compress, ..Default::default() };
    let mut c = client(server.port, trust, force_tcp, opts).await.unwrap();
    assert_eq!(c.transport_name().await, name);
    let local = tempfile::tempdir().unwrap();
    // The last sizes span several ranges, so they use parallel data streams.
    for (i, size) in [0, 1, 3, 4, 100_000, 8 * MIB, 8 * MIB + 1, 41 * MIB + 7].into_iter().enumerate() {
        let mut data = noise(size, i as u8);
        if compress {
            // Half the 1 MiB chunks compress well, some barely, some not at all.
            for (n, chunk) in data.chunks_mut(MIB).enumerate() {
                let zeros = chunk.len() * [0, 9, 11, 90][n % 4] / 100;
                chunk[..zeros].fill(0);
            }
        }
        let src = write(local.path(), "src", &data);
        for opts in [FORCE, CHECK] {
            std::fs::remove_dir_all(server.root().join("up")).ok();
            let r = c.push(&src, &format!("up/{size}"), opts).await.unwrap();
            assert_eq!((r.bytes, r.status), (size as u64, TransferStatus::Completed));
            assert!(std::fs::read(server.root().join(format!("up/{size}"))).unwrap() == data, "push of {size}");
        }
        let dst = local.path().join("down/dst");
        let r = c.pull(&format!("up/{size}"), &dst).await.unwrap();
        assert_eq!(r.bytes, size as u64);
        assert!(std::fs::read(&dst).unwrap() == data, "pull of {size}");
        assert_eq!(listing(local.path()), ["down", "down/dst", "src"], "no working files left");
        assert_eq!(listing(&server.root()), ["up".to_string(), format!("up/{size}")]);
    }
    c.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_plain_tcp() {
    roundtrip(&TestServer::start(|_| {}), None, true, false, "tcp").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_compressed_over_tls() {
    let s = TestServer::start(|o| o.compress = true);
    let pin = ServerTrust::Pinned(s.fingerprint.unwrap());
    roundtrip(&s, Some(pin), true, true, "tcp+tls").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_pinned_quic() {
    let s = TestServer::start(|_| {});
    let pin = ServerTrust::Pinned(s.fingerprint.unwrap());
    roundtrip(&s, Some(pin), false, false, "quic").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_mutual_tls_needs_no_token() {
    let certs = tempfile::tempdir().unwrap();
    shift::tls::keygen(certs.path(), &[], false).unwrap();
    let s = TestServer::start(|o| {
        o.tls_dir = Some(certs.path().into());
        o.auth_token = String::new();
    });
    let trust = ServerTrust::MutualTls(certs.path().into());
    roundtrip(&s, Some(trust.clone()), false, false, "quic").await;
    roundtrip(&s, Some(trust), true, false, "tcp+tls").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unchanged_files_are_skipped_and_corruption_is_repaired() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let data = noise(20 * MIB, 1);
    let src = write(local.path(), "f", &data);
    let mut c = s.client().await;
    c.push(&src, "f", CHECK).await.unwrap();
    let r = c.push(&src, "f", CHECK).await.unwrap();
    assert_eq!((r.status, r.bytes), (TransferStatus::Skipped, 0));
    // A different stream count must not affect the comparison.
    let opts = TransferOptions { streams: Some(3), ..Default::default() };
    let r = client(s.port, None, true, opts).await.unwrap().push(&src, "f", CHECK).await.unwrap();
    assert_eq!(r.status, TransferStatus::Skipped);

    let mut bad = data.clone();
    bad[12345] ^= 1;
    std::fs::write(s.root().join("f"), &bad).unwrap();
    let r = c.push(&src, "f", CHECK).await.unwrap();
    assert_eq!((r.status, r.bytes), (TransferStatus::Completed, data.len() as u64));
    assert!(std::fs::read(s.root().join("f")).unwrap() == data);
    let r = c.push(&src, "f", FORCE).await.unwrap();
    assert_eq!(r.status, TransferStatus::Completed, "--force always sends");
}

#[tokio::test(flavor = "multi_thread")]
async fn manifest_reports_what_is_needed() {
    let s = TestServer::start(|_| {});
    std::fs::create_dir_all(s.root()).unwrap();
    let entry = |path: &str, data: &[u8]| shift::ManifestEntry {
        path: path.into(),
        size: data.len() as u64,
        hash: *blake3::hash(data).as_bytes(),
    };
    write(&s.root(), "same", b"abc");
    write(&s.root(), "differs", b"abd");
    write(&s.root(), "empty", b"");
    let mut entries =
        vec![entry("same", b"abc"), entry("differs", b"abc"), entry("missing/x", b"abc"), entry("empty", b"")];
    // Enough to need several manifest messages.
    let long = "d/".repeat(200);
    entries.extend((0..5000).map(|i| entry(&format!("{long}{i}"), b"x")));
    let have = s.client().await.check_manifest(&entries).await.unwrap();
    assert_eq!(have[..4], [true, false, false, true]);
    assert_eq!(have.len(), entries.len());
    assert_eq!(listing(&s.root()), ["differs", "empty", "same"], "a query must not create directories");
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_transfers_do_not_interfere() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..4u8 {
        let data = noise(33 * MIB, i);
        let src = write(local.path(), &format!("s{i}"), &data);
        let (port, root) = (s.port, s.root());
        tasks.spawn(async move {
            let opts = TransferOptions { streams: Some(8), ..Default::default() };
            let mut c = client(port, None, true, opts).await.unwrap();
            let name = format!("d{i}");
            c.push(&src, &name, FORCE).await.unwrap();
            assert!(std::fs::read(root.join(&name)).unwrap() == data);
            c.pull(&name, &src.with_extension("back")).await.unwrap();
            assert!(std::fs::read(src.with_extension("back")).unwrap() == data);
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupted_push_resumes_from_verified_ranges() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let data = noise(100 * MIB, 7);
    let src = write(local.path(), "big.tar", &data);

    let proxy = Proxy::start(s.port, 50 * MIB, After::Dead).await;
    let opts = TransferOptions { streams: Some(2), ..Default::default() };
    let mut c = client(proxy.port, None, true, opts.clone()).await.unwrap();
    assert!(c.push(&src, "big.tar", FORCE).await.is_err());
    assert!(!s.root().join("big.tar").exists(), "a partial file must not appear under its final name");
    assert!(local.path().join("big.tar.shift_checkpoint").exists());

    // Restart the server and damage one range it did receive.
    let dir = s.stop().await;
    let part = dir.path().join("root/big.tar.shift.part");
    let mut bytes = std::fs::read(&part).unwrap();
    assert!(bytes[..8 * MIB] == data[..8 * MIB], "first range should have arrived");
    bytes[100] ^= 1;
    std::fs::write(&part, bytes).unwrap();
    let s = TestServer::start_in(dir, |_| {});

    // The stream count may differ between attempts.
    let opts = TransferOptions { streams: Some(5), ..opts };
    let mut c = client(s.port, None, true, opts).await.unwrap();
    let r = c.push(&src, "big.tar", CHECK).await.unwrap();
    assert!((1..=8).contains(&r.ranges_resumed), "resumed {} of {}", r.ranges_resumed, r.ranges_total);
    assert_eq!(r.bytes, (100 * MIB - r.ranges_resumed * 8 * MIB) as u64);
    assert!(std::fs::read(s.root().join("big.tar")).unwrap() == data);
    assert_eq!(listing(&s.root()), ["big.tar"]);
    assert_eq!(listing(local.path()), ["big.tar"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupted_pull_resumes() {
    let s = TestServer::start(|_| {});
    let data = noise(60 * MIB, 8);
    std::fs::create_dir_all(s.root()).unwrap();
    let served = write(&s.root(), "f", &data);
    let local = tempfile::tempdir().unwrap();
    let dst = local.path().join("f");
    // Emulate an interrupted download: two good ranges, one recorded but damaged.
    let source = shift::resume::SourceId::of(&served.metadata().unwrap());
    let mut cp = shift::resume::Checkpoint::open(&dst, source).unwrap();
    let plan = shift::base::plan_ranges(data.len() as u64);
    let mut part = vec![0u8; data.len()];
    for r in &plan[..3] {
        let (a, b) = (r.start as usize, r.end as usize);
        part[a..b].copy_from_slice(&data[a..b]);
        cp.record(*r, *blake3::hash(&data[a..b]).as_bytes()).unwrap();
    }
    drop(cp);
    part[plan[2].start as usize] ^= 1;
    write(local.path(), "f.shift.part", &part);

    let r = s.client().await.pull("f", &dst).await.unwrap();
    assert_eq!(r.ranges_resumed, 2);
    assert!(std::fs::read(&dst).unwrap() == data);
    assert_eq!(listing(local.path()), ["f"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_data_connections_are_replaced() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let data = noise(100 * MIB, 9);
    let src = write(local.path(), "f", &data);
    let proxy = Proxy::start(s.port, 30 * MIB, After::Recover).await;
    let opts = TransferOptions { streams: Some(4), ..Default::default() };
    let mut c = client(proxy.port, None, true, opts).await.unwrap();
    let r = c.push(&src, "f", FORCE).await.unwrap();
    assert!(r.stream_failures > 0);
    assert_eq!(r.bytes, data.len() as u64, "re-sent data is not counted twice");
    assert!(std::fs::read(s.root().join("f")).unwrap() == data);
}

#[tokio::test(flavor = "multi_thread")]
async fn source_changed_since_checkpoint_is_not_resumed() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let src = write(local.path(), "f", &noise(50 * MIB, 1));
    let proxy = Proxy::start(s.port, 30 * MIB, After::Dead).await;
    let mut c = client(proxy.port, None, true, TransferOptions::default()).await.unwrap();
    c.push(&src, "f", FORCE).await.unwrap_err();
    std::thread::sleep(std::time::Duration::from_millis(20));
    let new = noise(50 * MIB, 2);
    std::fs::write(&src, &new).unwrap();
    let r = s.client().await.push(&src, "f", FORCE).await;
    let r = match r {
        // The server may not have noticed yet that the first attempt is gone.
        Err(TransferError::RemoteError(_)) => {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            s.client().await.push(&src, "f", FORCE).await
        }
        r => r,
    };
    assert_eq!(r.unwrap().ranges_resumed, 0);
    assert!(std::fs::read(s.root().join("f")).unwrap() == new);
}

#[tokio::test(flavor = "multi_thread")]
async fn falls_back_from_quic_to_tls_over_tcp() {
    let s = TestServer::start(|_| {});
    // The proxy forwards only TCP, like a firewall that blocks UDP.
    let proxy = Proxy::start(s.port, usize::MAX >> 1, After::Dead).await;
    let pin = ServerTrust::Pinned(s.fingerprint.unwrap());
    let mut c = client(proxy.port, Some(pin), false, TransferOptions::default()).await.unwrap();
    assert_eq!(c.transport_name().await, "tcp+tls");
    let local = tempfile::tempdir().unwrap();
    c.push(&write(local.path(), "f", b"hi"), "f", CHECK).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn dual_stack() {
    let s = TestServer::start(|o| o.listen = "[::]:0".parse().unwrap());
    let opts = || connect_options(None, false);
    shift::Client::connect("127.0.0.1", s.port, &opts(), Default::default()).await.unwrap();
    if std::net::TcpListener::bind("[::1]:0").is_ok() {
        shift::Client::connect("::1", s.port, &opts(), Default::default()).await.unwrap();
        let trust = Some(ServerTrust::Pinned(s.fingerprint.unwrap()));
        let c =
            shift::Client::connect("::1", s.port, &connect_options(trust, false), Default::default()).await.unwrap();
        assert_eq!(c.transport_name().await, "quic");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn server_limits_are_enforced() {
    let s = TestServer::start(|o| {
        o.max_file_size = Some(10);
        o.allowed_extensions = Some(vec!["bin".into(), ".TXT".into()]);
        o.max_sessions_per_ip = 2;
    });
    let local = tempfile::tempdir().unwrap();
    let src = write(local.path(), "f", b"0123456789");
    let big = write(local.path(), "big", b"0123456789a");
    let mut c = s.client().await;
    c.push(&src, "a.bin", CHECK).await.unwrap();
    c.push(&src, "a.txt", CHECK).await.unwrap();
    assert!(c.push(&src, "a.exe", CHECK).await.is_err());
    assert!(c.push(&src, "a", CHECK).await.is_err());
    assert!(c.push(&big, "b.bin", CHECK).await.is_err());
    // Refusals leave the session usable.
    c.push(&src, "c.bin", CHECK).await.unwrap();
    assert_eq!(listing(&s.root()), ["a.bin", "a.txt", "c.bin"]);

    let mut c2 = s.client().await;
    c2.push(&src, "d.bin", CHECK).await.unwrap();
    let mut c3 = s.client().await;
    let e = c3.push(&src, "e.bin", CHECK).await.unwrap_err();
    assert!(e.to_string().contains("too many sessions"), "{e}");
    c2.close().await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    s.client().await.push(&src, "e.bin", CHECK).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_are_reported_cleanly() {
    let s = TestServer::start(|_| {});
    std::fs::create_dir_all(s.root().join("dir")).unwrap();
    let local = tempfile::tempdir().unwrap();
    let src = write(local.path(), "f", b"x");
    let mut c = s.client().await;
    let dst = local.path().join("missing");
    let e = c.pull("nope", &dst).await.unwrap_err();
    assert!(e.to_string().contains("not found"), "{e}");
    assert!(!dst.exists());
    assert!(c.pull("dir", &dst).await.is_err());
    let e = c.push(&src, "dir", CHECK).await.unwrap_err();
    assert!(e.to_string().contains("directory"), "{e}");
    c.push(&src, "dir/f", CHECK).await.unwrap();
}
