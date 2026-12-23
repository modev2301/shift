<h1 align="center">shift</h1>

<p align="center">
  <b>Copy files fast, over any network, and know they arrived intact.</b><br>
  Parallel, resumable, authenticated file transfer in a single binary.
</p>

<p align="center">
  <a href="https://github.com/modev2301/shift/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/modev2301/shift/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://www.rust-lang.org/"><img alt="Rust 1.88+" src="https://img.shields.io/badge/rust-1.88%2B-orange.svg"></a>
  <a href="https://opensource.org/licenses/MIT"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-blue.svg"></a>
</p>

```console
$ shift login nas.local
$ shift -r photos backup.tar nas.local:/
$ shift ls nas.local:/
  300.00 MiB  backup.tar
           -  photos/
$ shift -r nas.local:/photos ./restored
```

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/benchmark-dark.svg">
  <img alt="Seconds over an emulated WAN: shift, rsync with BBR, rsync with default settings. One new 64 MiB file: 3.6, 4.8, 45. 1,000 new files of 16 KiB: 1.3, 2.1, 3.5. An edited 512 MiB file: 0.8, 1.6, 1.5. 2,000 unchanged files: 0.3, 0.9, 1.0." src="docs/img/benchmark-light.svg">
</picture>

<sub>Encrypted uploads over an emulated link: 40 ms round trip, 0.1% packet loss, 200 Mbit/s. Shift
asks Linux for BBR congestion control. rsync gets it only if the system is configured that way, so
both are shown. [Method, more tools, all numbers and caveats](docs/BENCHMARKS.md).</sub>

## Why shift

- **Fast where scp is slow.** Big files are split across parallel streams, and small ones are sent
  many per round trip, so neither latency nor a lost packet holds everything up.
- **Picks up where it stopped.** Lose the connection or kill either side, then run the same command
  again. Data that already arrived is verified, not sent again.
- **Never leaves a half-written file.** Each file is checked with BLAKE3 on the receiving disk and
  only then given its name.
- **Sends only what changed.** Files that are up to date are skipped, thousands in a fraction of a
  second. Of an edited file only the changed parts are sent, even if data was inserted or moved.
- **Always encrypted, nothing to set up.** TLS 1.3 with a post-quantum key exchange is the default.
  There are no certificates to manage: the token itself exposes an interceptor.
- **One port, one binary.** No SSH accounts, no port ranges, no runtime
  dependencies.

## Install

With Rust 1.88 or newer and a C compiler, on Linux, macOS or Windows:

```bash
cargo install --locked --git https://github.com/modev2301/shift
```

The one binary is both client and server.

> [!NOTE]
> `shift` is also a builtin of bash, zsh and other shells, which would win. Add this line to your
> shell's startup file, and in scripts write `env shift`:
>
> ```bash
> alias shift='env shift'
> ```

## Get started

**1. Start a server.** The first start writes a `config.toml` with a random token. Allow TCP port
8080 through the firewall.

```console
$ shift server
Created config.toml with a random auth_token.
Listening on [::]:8080, serving ./downloads
```

**2. Log in**, once on each client. Paste the `auth_token` from the server's `config.toml`:

```console
$ shift login server.example.com
```

**3. Copy something.**

```console
$ shift backup.tar server.example.com:/
```

## Everyday use

| | |
|---|---|
| Upload a file | `shift a.iso host:/isos/` |
| Upload under another name | `shift a.iso host:/isos/b.iso` |
| Upload a directory | `shift -r project host:/backup/` |
| Upload only its contents | `shift -r project/ host:/backup/` |
| Download a file | `shift host:/isos/a.iso ./` |
| Download a directory | `shift -r host:/backup/project ./` |
| See what is there | `shift ls host:/backup`, or `ls -r` for everything |
| Resume, or send what changed | run the same command again |
| Use another port, or IPv6 | `shift a.iso host:9000:/` or `shift a.iso '[2001:db8::1]:/'` |
| Use a token without `login` | set `SHIFT_AUTH_TOKEN` |

A file is up to date if its size and modification time are the same on both sides. If only the size
is, shift compares the content. This is what rsync does, too; `--checksum` always compares.

Paths are relative to the directory the server serves; nothing outside it can be reached.
Modification times and permissions are kept, except that received files are never writable by group
or others. Symlinks and empty directories are not copied.

The exit status is 0 only if every file made it. For scripts, `--json` prints one object per file:

```json
{"file":"backup.tar","status":"completed","bytes":314572800,"duration_ms":556,"throughput_mib_s":538.8,"streams_peak":8,"ranges_resumed":0,"transport":"tcp+tls", ...}
```

<details>
<summary><b>All options</b></summary>

| Option | |
|---|---|
| `-r`, `--recursive` | Copy directories |
| `--force` | Transfer files even if the other side already has identical ones |
| `--checksum` | Compare the content of files even if size and modification time are the same |
| `-W`, `--whole-file` | Send changed files in full |
| `--streams N` | Fix the number of parallel streams (default: adapts to the link) |
| `--stats` | Statistics for each file |
| `--json` | One JSON object per file on stdout |
| `--pin FINGERPRINT` | Accept only the server with this certificate fingerprint |
| `--tls`, `--tls-dir DIR` | Mutual TLS with the certificates in `DIR` (default `$TLS_CERT_DIR` or `./tls-certs`) |
| `--plaintext` | Do not encrypt. The server has to allow it |
| `-c`, `--config FILE` | Configuration file (default `./config.toml`) |

</details>

## Security

| Mode | Server is verified by | Client is verified by | Encrypted |
|---|---|---|---|
| default | token | token | yes |
| `--pin` | fingerprint and token | token | yes |
| `--tls` | certificate | certificate | yes |
| `--plaintext` | token | token | no; servers refuse it unless configured otherwise |

The token never crosses the network: both sides prove that they know it, for this one encrypted
connection. Someone in between who decrypts and forwards the traffic fails that check, and the
transfer stops before any file name is sent. Shift never falls back to plaintext.

For mutual TLS, create the certificates once. The server then turns away everyone without one:

```bash
shift tls-keygen ./tls-certs --san server.example.com
shift server --tls
shift --tls backup.tar server.example.com:/
```

Clients need `ca.pem`, `client.pem` and `client-key.pem` from that directory.

[SECURITY.md](SECURITY.md) has the threat model, including what shift does *not* protect against. It
has not been audited independently.

## Configuration

Everything has a default. The most useful server settings in `config.toml`:

```toml
[server]
port = 8080
output_directory = "./downloads"  # the only directory clients can reach
access = "read-write"             # or "read-only", "write-only"
max_file_size = 1073741824        # bytes

[security]
auth_token = "..."                # SHIFT_AUTH_TOKEN takes precedence
allow_plaintext = false           # true: also serve clients that use --plaintext
```

[config.toml](config.toml) lists them all.

**On long or lossy links**, let the sending machine use BBR congestion control. Shift asks Linux for
it automatically; if the kernel does not offer it:

```bash
sudo modprobe tcp_bbr && sudo sysctl net.ipv4.tcp_allowed_congestion_control="reno cubic bbr"
```

## How it works

```mermaid
flowchart LR
    F[Source file] --> R[8 MiB ranges]
    R --> S1[stream 1] & S2[stream 2] & S3[stream …]
    S1 & S2 & S3 --> P[NAME.shift.part]
    P --> H{BLAKE3 of file<br>on disk matches?}
    H -- yes --> D[renamed to NAME]
    H -- no --> X[reported as failed]
```

Streams take ranges from a shared queue, so a slow or broken stream holds up only what it was
carrying, and that is handed to another. Shift adds streams for as long as that raises throughput.
Each range is hashed once on either side, and those hashes combine into that of the file. Files up
to 512 KiB skip all this and travel inside the request.

[docs/PROTOCOL.md](docs/PROTOCOL.md) describes the protocol in full.

### When to use something else

- **rsync**, for deletions, symlinks, ownership and other metadata, or if all you have is SSH. It
  also uses less CPU time to update large files that hardly changed.
- **rclone**, for cloud storage.

## As a library

```rust
let connect = ConnectOptions { token: Some(token), ..Default::default() };
let mut client = Client::connect("server", 8080, &connect, TransferOptions::default()).await?;
let report = client.push("data.bin".as_ref(), "backup/data.bin", PushOptions::default()).await?;
```

The server embeds just as easily; `cargo doc --open` has the details.

## Contributing

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Ideas for what to work on are in the [roadmap](docs/ROADMAP.md). Please report vulnerabilities as
described in [SECURITY.md](SECURITY.md), not in public issues.

## License

MIT
