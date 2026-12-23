//! Transfers against an in-process server.

mod common;

use common::*;
use shift::{PushOptions, ServerTrust, TransferError, TransferOptions, TransferStatus};

const CHECK: PushOptions = PushOptions { skip_unchanged: true, always_compare_content: false, known_hash: None };
const FORCE: PushOptions = PushOptions { skip_unchanged: false, always_compare_content: false, known_hash: None };

/// Push and pull files of awkward sizes over one connection.
async fn roundtrip(server: &TestServer, trust: Option<ServerTrust>, compress: bool, name: &str) {
    let opts = TransferOptions { compress, ..Default::default() };
    let mut c = client(server.port, trust, opts).await.unwrap();
    assert_eq!(c.transport_name(), name);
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
        std::fs::remove_dir_all(local.path().join("down")).ok();
        let dst = local.path().join("down/dst");
        let r = c.pull(&format!("up/{size}"), &dst).await.unwrap();
        assert_eq!(r.bytes, size as u64);
        assert!(std::fs::read(&dst).unwrap() == data, "pull of {size}");
        assert_eq!(listing(local.path()), ["down", "down/dst", "src"], "no working files left");
        assert_eq!(listing(&server.root()), ["up".to_string(), format!("up/{size}")]);
    }
    c.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_plain_tcp() {
    roundtrip(&TestServer::start(|_| {}), None, false, "tcp").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_compressed_over_tls() {
    let s = TestServer::start(|o| o.compress = true);
    let pin = ServerTrust::Pinned(s.fingerprint.unwrap());
    roundtrip(&s, Some(pin), true, "tcp+tls").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roundtrip_pinned_tls() {
    let s = TestServer::start(|_| {});
    let pin = ServerTrust::Pinned(s.fingerprint.unwrap());
    roundtrip(&s, Some(pin), false, "tcp+tls").await;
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
    roundtrip(&s, Some(trust), false, "tcp+tls").await;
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
    let r = client(s.port, None, opts).await.unwrap().push(&src, "f", CHECK).await.unwrap();
    assert_eq!(r.status, TransferStatus::Skipped);

    let mut bad = data.clone();
    bad[12345] ^= 1;
    std::fs::write(s.root().join("f"), &bad).unwrap();
    let r = c.push(&src, "f", CHECK).await.unwrap();
    assert_eq!((r.status, r.bytes), (TransferStatus::Completed, 64 << 10), "only the damaged block");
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
            let mut c = client(port, None, opts).await.unwrap();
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
    let mut c = client(proxy.port, None, opts.clone()).await.unwrap();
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
    let mut c = client(s.port, None, opts).await.unwrap();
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
        let file = std::fs::File::open(&served).unwrap();
        cp.record(*r, shift::integrity::hash_part(&file, *r, data.len() as u64).unwrap()).unwrap();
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
    let mut c = client(proxy.port, None, opts).await.unwrap();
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
    let mut c = client(proxy.port, None, TransferOptions::default()).await.unwrap();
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
async fn dual_stack() {
    let s = TestServer::start(|o| o.listen = "[::]:0".parse().unwrap());
    let opts = || connect_options(None);
    shift::Client::connect("127.0.0.1", s.port, &opts(), Default::default()).await.unwrap();
    if std::net::TcpListener::bind("[::1]:0").is_ok() {
        shift::Client::connect("::1", s.port, &opts(), Default::default()).await.unwrap();
        let trust = Some(ServerTrust::Pinned(s.fingerprint.unwrap()));
        let c = shift::Client::connect("::1", s.port, &connect_options(trust), Default::default()).await.unwrap();
        assert_eq!(c.transport_name(), "tcp+tls");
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
    c2.close();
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

#[tokio::test(flavor = "multi_thread")]
async fn times_and_permissions_are_preserved() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_234_567_890);
    let mut c = s.client().await;
    // Also with several ranges, where writes happen on other streams.
    for (i, (size, _mode, _want)) in
        [(5, 0o600, 0o600), (20 * MIB, 0o755, 0o755), (0, 0o444, 0o444), (1, 0o777, 0o755)].into_iter().enumerate()
    {
        let src = write(local.path(), &format!("src{i}"), &noise(size, 1));
        std::fs::File::options().write(true).open(&src).unwrap().set_modified(time).unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&src, std::os::unix::fs::PermissionsExt::from_mode(_mode)).unwrap();
        let (up, down) = (s.root().join(format!("f{i}")), local.path().join(format!("down{i}")));
        c.push(&src, &format!("f{i}"), CHECK).await.unwrap();
        c.pull(&format!("f{i}"), &down).await.unwrap();
        for p in [up, down] {
            let meta = std::fs::metadata(&p).unwrap();
            assert_eq!(meta.modified().unwrap(), time);
            #[cfg(unix)]
            assert_eq!(std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o777, _want, "{p:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn remote_directories_can_be_listed() {
    let s = TestServer::start(|_| {});
    let root = s.root();
    write(&root, "a/b/c", b"123");
    write(&root, "a/z", b"");
    write(&root, "a/z.shift.part", b"unfinished");
    #[cfg(unix)]
    std::os::unix::fs::symlink("/etc", root.join("a/link")).unwrap();
    let mut c = s.client().await;
    let show = |l: &shift::Listing| {
        l.entries
            .iter()
            .map(|e| format!("{}{}:{}", e.path, if e.is_dir { "/" } else { "" }, e.size))
            .collect::<Vec<_>>()
    };
    let l = c.list("a", true).await.unwrap();
    assert_eq!(show(&l), ["b/:0", "b/c:3", "z:0"]);
    assert_eq!(l.skipped, cfg!(unix) as u64);
    assert_eq!(show(&c.list("a/", false).await.unwrap()), ["b/:0", "z:0"]);
    assert_eq!(show(&c.list("", false).await.unwrap()), ["a/:0"]);
    assert_eq!(show(&c.list("a/b/c", true).await.unwrap()), [":3"]);
    assert!(c.list("missing", true).await.is_err());

    // More entries than fit in one frame. The session is still usable after the refusal above.
    for i in 0..3000 {
        write(&root, &format!("many/{i:0>60}"), b"");
    }
    let l = c.list("many", true).await.unwrap();
    assert_eq!(l.entries.len(), 3000);
    assert!(l.entries.is_sorted_by(|a, b| a.path < b.path));
}

/// Many small files, with fewer sessions allowed than the client would like to use.
#[tokio::test(flavor = "multi_thread")]
async fn batches_survive_a_session_limit() {
    use shift::batch::{run, Item};
    // Sizes around the limits for inline files, and beyond the batch size together.
    let size = |i: usize| [100, 0, 512 * 1024, 512 * 1024 + 1, 30_000][i % 5];
    // With the check for unchanged files, or with compression, files are not sent inline.
    for (limit, check, compress) in
        [(1, false, false), (3, false, false), (100, false, false), (3, true, false), (3, false, true)]
    {
        let s = TestServer::start(|o| o.max_sessions_per_ip = limit);
        let local = tempfile::tempdir().unwrap();
        let push_opts = if check { CHECK } else { FORCE };
        let items = |pull: bool| -> Vec<Item> {
            (0..60usize)
                .map(|i| {
                    let (remote, name) = (format!("d/{i}"), format!("src/{i}"));
                    if pull {
                        let local = local.path().join(format!("down/{i}"));
                        Item::Pull {
                            remote,
                            local,
                            size: size(i) as u64,
                            opts: shift::PullOptions { skip_unchanged: check, ..Default::default() },
                        }
                    } else {
                        let local = write(local.path(), &name, &noise(size(i), i as u8));
                        Item::Push { local, remote, size: size(i) as u64, opts: push_opts }
                    }
                })
                .chain([if pull {
                    let local = local.path().join("down/missing");
                    Item::Pull { remote: "missing".into(), local, size: 1, opts: Default::default() }
                } else {
                    let local = local.path().join("missing");
                    Item::Push { local, remote: "missing".into(), size: 1, opts: push_opts }
                }])
                .collect()
        };
        let opts = TransferOptions { compress, ..Default::default() };
        let mut c = client(s.port, None, opts).await.unwrap();
        let again = if check { TransferStatus::Skipped } else { TransferStatus::Completed };
        for (pull, want) in [(false, TransferStatus::Completed), (true, TransferStatus::Completed), (true, again)] {
            let (mut ok, mut failed) = (0, 0);
            run(&mut c, items(pull), |_, r| match r {
                Ok(r) if r.status == want => ok += 1,
                Ok(r) => panic!("{r:?}"),
                Err(_) => failed += 1,
            })
            .await;
            assert_eq!((ok, failed), (60, 1), "limit {limit}, pull {pull}, {want:?}");
        }
        for i in 0..60 {
            assert!(std::fs::read(local.path().join(format!("down/{i}"))).unwrap() == noise(size(i), i as u8));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_differences_are_sent() {
    let s = TestServer::start(|_| {});
    let local = tempfile::tempdir().unwrap();
    let opts = |streams| TransferOptions { streams, ..Default::default() };
    let old = noise(60 * MIB, 1);
    // Many small changes, one inserted block, and data appended.
    let mut new = old.clone();
    new.iter_mut().step_by(5 * MIB).for_each(|b| *b ^= 1);
    new.splice(30 * MIB..30 * MIB, noise(100_000, 2));
    new.extend(noise(MIB, 3));
    let big_change = [&old[..20 * MIB], &noise(40 * MIB, 4)].concat();
    for (new, limit) in [(&new, 8 * MIB), (&big_change, 41 * MIB), (&old[..2 * MIB].to_vec(), MIB / 2)] {
        for streams in [None, Some(1), Some(4)] {
            let mut c = client(s.port, None, opts(streams)).await.unwrap();
            let src = write(local.path(), "src", new);
            write(&s.root(), "f", &old);
            let r = c.push(&src, "f", CHECK).await.unwrap();
            assert!(r.bytes <= limit as u64 && r.bytes + r.bytes_reused == new.len() as u64, "{r:?}");
            assert!(&std::fs::read(s.root().join("f")).unwrap() == new);

            let dst = write(local.path(), "dst", &old);
            let r = c.pull("f", &dst).await.unwrap();
            assert!(r.bytes <= limit as u64 && r.bytes + r.bytes_reused == new.len() as u64, "{r:?}");
            assert!(&std::fs::read(&dst).unwrap() == new);
        }
    }
    assert_eq!(listing(local.path()), ["dst", "src"]);
    assert_eq!(listing(&s.root()), ["f"]);

    // Nothing in common, switched off, and a server that must not reveal what it has.
    let src = write(local.path(), "src", &noise(60 * MIB, 9));
    let mut c = client(s.port, None, opts(None)).await.unwrap();
    assert_eq!(c.push(&src, "f", CHECK).await.unwrap().bytes_reused, 0);
    write(&s.root(), "f", &old);
    let src = write(local.path(), "src", &new);
    let off = TransferOptions { whole_files: true, ..Default::default() };
    let r = client(s.port, None, off).await.unwrap().push(&src, "f", CHECK).await.unwrap();
    assert_eq!(r.bytes_reused, 0);
    let s = TestServer::start(|o| o.access.read = false);
    write(&s.root(), "f", &old);
    let r = client(s.port, None, opts(None)).await.unwrap().push(&src, "f", CHECK).await.unwrap();
    assert_eq!(r.bytes_reused, 0);
    assert!(std::fs::read(s.root().join("f")).unwrap() == new);
}

/// Size and modification time decide, and content only if they leave it open.
#[tokio::test(flavor = "multi_thread")]
async fn up_to_date_files_are_recognised() {
    let s = TestServer::start(|_| {});
    let d = tempfile::tempdir().unwrap();
    let mut c = s.client().await;
    let strict = PushOptions { always_compare_content: true, ..CHECK };
    let strict_pull = shift::PullOptions { skip_unchanged: true, always_compare_content: true };
    let quick_pull = shift::PullOptions { skip_unchanged: true, ..Default::default() };
    for size in [100, 9 * MIB] {
        let (a, b) = (noise(size, 1), noise(size, 2));
        let src = write(d.path(), "f", &a);
        let mtime = std::fs::metadata(&src).unwrap().modified().unwrap();
        let set = |p: &std::path::Path, content: &[u8], t| {
            std::fs::write(p, content).unwrap();
            std::fs::File::options().write(true).open(p).unwrap().set_modified(t).unwrap();
        };
        let remote = s.root().join("f");
        let later = mtime + std::time::Duration::from_secs(1);
        for (content, time, opts, pull, skip) in [
            (&a, mtime, CHECK, quick_pull, true),
            (&a, later, CHECK, quick_pull, true),
            (&b, later, CHECK, quick_pull, false),
            // Indistinguishable without reading, as with rsync.
            (&b, mtime, CHECK, quick_pull, true),
            (&b, mtime, strict, strict_pull, false),
            (&a, mtime, strict, strict_pull, true),
        ] {
            let expected = if skip { TransferStatus::Skipped } else { TransferStatus::Completed };
            set(&remote, content, time);
            assert_eq!(c.push(&src, "f", opts).await.unwrap().status, expected);
            assert!(skip || std::fs::read(&remote).unwrap() == a);

            set(&remote, &a, mtime);
            let local = d.path().join("local");
            set(&local, content, time);
            assert_eq!(c.pull_with("f", &local, pull).await.unwrap().status, expected);
            assert!(skip || std::fs::read(&local).unwrap() == a);
        }
    }
}

/// Data from different versions of the source must not end up in one file.
#[tokio::test(flavor = "multi_thread")]
async fn source_changing_during_transfer_is_noticed() {
    use std::io::{Seek, Write};
    let old = noise(60 * MIB, 1);
    for push in [true, false] {
        for append in [true, false] {
            let s = TestServer::start(|_| {});
            let local = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(s.root()).unwrap();
            let (from, to) = if push { (local.path().into(), s.root()) } else { (s.root(), local.path().into()) };
            let src = write(&from, "f", &old);
            let gate = Gate::start(s.port, 30 * MIB).await;
            let opts = TransferOptions { streams: Some(1), ..Default::default() };
            let mut c = client(gate.port, None, opts).await.unwrap();
            let change = async {
                gate.reached.notified().await;
                let mut f = std::fs::File::options().write(true).open(&src).unwrap();
                // The beginning has been sent by now.
                f.seek(if append { std::io::SeekFrom::End(0) } else { std::io::SeekFrom::Start(0) }).unwrap();
                f.write_all(b"changed").unwrap();
                drop(f);
                gate.resume.notify_one();
            };
            let dst = to.join("f");
            let transfer = async {
                if push {
                    c.push(&src, "f", FORCE).await
                } else {
                    c.pull("f", &dst).await
                }
            };
            let (result, ()) = tokio::join!(transfer, change);
            // What a growing file contained at the beginning is still consistent.
            assert_eq!(result.is_ok(), append, "push {push}: {result:?}");
            assert_eq!(dst.exists(), append);
            assert!(!append || std::fs::read(&dst).unwrap() == old);
        }
    }
}
