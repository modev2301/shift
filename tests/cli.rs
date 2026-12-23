//! The `shift` binary, as users run it.

mod common;

use common::{listing, noise, write, After, Proxy, MIB};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};

const TOKEN: &str = "a-token-for-the-cli-tests";

struct Env {
    dir: tempfile::TempDir,
}

struct Running {
    child: Child,
    port: u16,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "config.toml", b"[server]\naddress = '127.0.0.1'\nport = 0\noutput_directory = 'root'\n");
        Self { dir }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_shift"));
        c.args(args).current_dir(self.path());
        c.env("HOME", self.path()).env("USERPROFILE", self.path()).env("SHIFT_AUTH_TOKEN", TOKEN);
        c.env_remove("TLS_CERT_DIR").env_remove("RUST_LOG");
        c
    }

    fn run(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    fn server(&self, args: &[&str]) -> Running {
        let child = self.cmd(&["server"]).args(args).stderr(Stdio::piped()).spawn().unwrap();
        // Created first, so that a panic below still stops the server.
        let mut server = Running { child, port: 0 };
        let mut lines = BufReader::new(server.child.stderr.take().unwrap()).lines();
        server.port = loop {
            let line = lines.next().expect("server exited").unwrap();
            if let Some(rest) = line.strip_prefix("Listening on 127.0.0.1:") {
                break rest.split(',').next().unwrap().parse().unwrap();
            }
        };
        std::thread::spawn(move || lines.for_each(drop));
        server
    }
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

fn reports(o: &Output) -> Vec<serde_json::Value> {
    String::from_utf8_lossy(&o.stdout).lines().map(|l| serde_json::from_str(l).unwrap()).collect()
}

#[test]
fn push_and_pull() {
    let e = Env::new();
    let s = e.server(&[]);
    let host = format!("127.0.0.1:{}", s.port);
    write(e.path(), "src/a.txt", b"aaa");
    write(e.path(), "src/sub/b.bin", &noise(9 * MIB, 1));
    write(e.path(), "src/empty", b"");

    let o = e.run(&["-r", "src", &format!("{host}:/backup")]);
    assert!(o.status.success(), "{}", stderr(&o));
    let want =
        ["backup", "backup/src", "backup/src/a.txt", "backup/src/empty", "backup/src/sub", "backup/src/sub/b.bin"];
    assert_eq!(listing(&e.path().join("root")), want);

    // Second run: everything is unchanged, reported as JSON.
    let o = e.run(&["--json", "-r", "src", &format!("{host}:/backup")]);
    assert!(o.status.success());
    let r = reports(&o);
    assert_eq!(r.len(), 3);
    assert!(r.iter().all(|r| r["status"] == "skipped"));

    let o = e.run(&["--stats", &format!("me@{host}:/backup/src/sub/b.bin"), "got/"]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stderr(&o).contains("ignoring user"));
    assert!(std::fs::read(e.path().join("got/b.bin")).unwrap() == noise(9 * MIB, 1));
}

#[test]
fn failures_give_nonzero_exit_status() {
    let e = Env::new();
    let s = e.server(&[]);
    let dest = format!("127.0.0.1:{}:/", s.port);
    write(e.path(), "good", b"good");
    write(e.path(), "root/taken/x", b"");
    write(e.path(), "taken", b"collides with a directory");
    // One failure among several files: the others are still sent, but the exit status reports it.
    let o = e.run(&["--json", "good", "taken", &dest]);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    let mut status: Vec<_> = reports(&o).iter().map(|r| r["status"].as_str().unwrap().to_string()).collect();
    status.sort();
    assert_eq!(status, ["completed", "failed"]);
    assert_eq!(std::fs::read(e.path().join("root/good")).unwrap(), b"good");

    for args in [
        vec!["missing", &dest],
        vec!["good", "127.0.0.1:1:/"],
        vec!["good", "other-local-file"],
        vec!["../good", "host:notaport:/x"],
        vec![&*format!("{dest}missing"), "."],
    ] {
        let o = e.run(&args);
        assert_eq!(o.status.code(), Some(1), "{args:?}: {}", stderr(&o));
    }
    let o = e.cmd(&["good", &dest]).env("SHIFT_AUTH_TOKEN", "wrong").output().unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(stderr(&o).contains("rejected the token"), "{}", stderr(&o));
}

#[test]
fn server_refuses_insecure_configuration() {
    let e = Env::new();
    let run = |token: &str, args: &[&str]| e.cmd(args).env("SHIFT_AUTH_TOKEN", token).output().unwrap();
    for (token, args) in [
        ("", &["server"][..]),
        ("shift_default_token", &["server"]),
        (TOKEN, &["server", "--tls-dir", "missing"]),
        (TOKEN, &["server", "--tls"]),
        (TOKEN, &["--tls", "server"]),
    ] {
        let o = run(token, args);
        assert_eq!(o.status.code(), Some(1), "{args:?}");
        assert!(!stderr(&o).contains("Listening") && !stderr(&o).contains("mutual auth enabled"), "{}", stderr(&o));
    }
}

#[test]
fn only_the_server_creates_a_config() {
    let e = Env::new();
    write(e.path(), "f", b"");
    e.run(&["--config", "new.toml", "f", "127.0.0.1:1:/"]);
    assert!(!e.path().join("new.toml").exists(), "a client must not create one");
    // Stops at the missing certificates, after having created the file.
    e.run(&["server", "--config", "new.toml", "--tls-dir", "missing"]);
    let config = shift::Config::load(&e.path().join("new.toml")).unwrap();
    assert_eq!(config.security.auth_token.len(), 64);
}

#[test]
fn encrypted_modes() {
    let e = Env::new();
    write(e.path(), "f", b"data");
    assert!(e.run(&["tls-keygen", "certs", "--san", "127.0.0.1"]).status.success());
    {
        let s = e.server(&["--tls-dir", "certs"]);
        let dest = format!("127.0.0.1:{}:/", s.port);
        let o = e.run(&["--tls-dir", "certs", "--json", "f", &dest]);
        assert!(o.status.success(), "{}", stderr(&o));
        assert_eq!(reports(&o)[0]["transport"], "tcp+tls");
        assert!(!e.run(&["f", &dest]).status.success(), "a token is not enough");
        assert!(!e.run(&["--plaintext", "f", &dest]).status.success());
    }
    let s = e.server(&[]);
    let dest = format!("127.0.0.1:{}:/", s.port);
    let print = shift::tls::self_signed_server_config(&e.path().join(".shift")).unwrap().1;
    let o = e.run(&["--pin", &shift::utils::to_hex(&print), "--force", "f", &dest]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(!e.run(&["--pin", &"0".repeat(64), "--force", "f", &dest]).status.success());
    let o = e.run(&["--json", "--force", "f", &dest]);
    assert_eq!(reports(&o)[0]["transport"], "tcp+tls", "encrypted by default");
    let o = e.run(&["--plaintext", "--force", "f", &dest]);
    assert!(!o.status.success() && stderr(&o).contains("may not allow plaintext"), "{}", stderr(&o));
}

/// Kill the server process in the middle of a transfer, restart it, and run the command again.
#[test]
fn resume_after_server_is_killed() {
    let e = Env::new();
    let data = noise(100 * MIB, 3);
    write(e.path(), "big", &data);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut s = e.server(&[]);
    let proxy = rt.block_on(Proxy::start(s.port, 60 * MIB, After::Dead));
    let client = e
        .cmd(&["--streams", "2", "big", &format!("127.0.0.1:{}:/", proxy.port)])
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    rt.block_on(proxy.cut.cancelled());
    s.child.kill().unwrap(); // SIGKILL
    let out = client.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(listing(&e.path().join("root")), ["big.shift.part"]);

    let s = e.server(&[]);
    let o = e.run(&["--json", "big", &format!("127.0.0.1:{}:/", s.port)]);
    assert!(o.status.success(), "{}", stderr(&o));
    let r = &reports(&o)[0];
    assert!(r["ranges_resumed"].as_u64().unwrap() >= 1, "{r}");
    assert!(r["bytes"].as_u64().unwrap() < data.len() as u64);
    assert!(std::fs::read(e.path().join("root/big")).unwrap() == data);
}

#[test]
fn recursive_download_and_ls() {
    let e = Env::new();
    let s = e.server(&[]);
    let host = format!("127.0.0.1:{}", s.port);
    write(e.path(), "root/proj/a.txt", b"aaa");
    write(e.path(), "root/proj/sub/b.bin", &noise(9 * MIB, 1));
    write(e.path(), "root/proj/sub/empty", b"");

    let o = e.run(&["ls", &format!("{host}:/proj")]);
    let out = String::from_utf8_lossy(&o.stdout).into_owned();
    assert!(o.status.success() && out.contains("a.txt") && out.contains("sub/") && !out.contains("b.bin"), "{out}");
    let o = e.run(&["ls", "-r", "--json", &format!("{host}:/proj")]);
    assert_eq!(reports(&o).len(), 4);

    let files = ["a.txt", "sub", "sub/b.bin", "sub/empty"];
    let o = e.run(&["-r", &format!("{host}:/proj"), "got"]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stderr(&o).contains("3 transferred"), "{}", stderr(&o));
    assert_eq!(listing(&e.path().join("got/proj")), files);
    assert!(std::fs::read(e.path().join("got/proj/sub/b.bin")).unwrap() == noise(9 * MIB, 1));
    let o = e.run(&["-r", &format!("{host}:/proj/"), "contents"]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert_eq!(listing(&e.path().join("contents")), files);

    // Only what differs is fetched again.
    write(e.path(), "got/proj/a.txt", b"bbb");
    let o = e.run(&["-r", &format!("{host}:/proj"), "got"]);
    assert!(stderr(&o).contains("1 transferred") && stderr(&o).contains("2 unchanged"), "{}", stderr(&o));
    assert_eq!(std::fs::read(e.path().join("got/proj/a.txt")).unwrap(), b"aaa");

    let (a, b) = (format!("{host}:/proj/a.txt"), format!("{host}:/proj/sub/b.bin"));
    assert!(e.run(&[&a, &b, "two/"]).status.success());
    assert_eq!(listing(&e.path().join("two")), ["a.txt", "b.bin"]);
    for args in [
        vec![&*a, &a, "two/"],
        vec![&a, &b, "not-a-directory"],
        vec![&a, "other:/x", "two/"],
        vec!["-r", &*format!("{host}:/missing"), "two/"],
        vec![&format!("{host}:/"), "two/"],
    ] {
        assert_eq!(e.run(&args).status.code(), Some(1), "{args:?}");
    }
}

#[test]
fn login_saves_a_working_token() {
    let e = Env::new();
    let s = e.server(&[]);
    let host = format!("127.0.0.1:{}", s.port);
    let run = |args: &[&str], input: &str| {
        use std::io::Write;
        let mut c = e.cmd(args);
        c.env_remove("SHIFT_AUTH_TOKEN").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = c.spawn().unwrap();
        let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
        child.wait_with_output().unwrap()
    };
    let ls = format!("{host}:/");
    let o = run(&["ls", &ls], "");
    assert!(!o.status.success() && stderr(&o).contains("shift login"), "{}", stderr(&o));
    assert!(!run(&["login", &host], "wrong\n").status.success());
    assert!(!run(&["ls", &ls], "").status.success(), "a wrong token is not saved");
    assert!(run(&["login", &host], &format!("{TOKEN}\n")).status.success());
    assert!(run(&["ls", &ls], "").status.success());
    assert!(run(&["logout", &host], "").status.success());
    assert!(!run(&["ls", &ls], "").status.success());
}
