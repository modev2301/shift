# Shift

[![CI](https://github.com/modev2301/shift/actions/workflows/ci.yml/badge.svg)](https://github.com/modev2301/shift/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Rust](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org/)

Shift copies files to and from a server over parallel TCP, TLS or QUIC streams. Transfers are
authenticated, resumable, and verified end to end with BLAKE3. It runs on Linux, macOS and Windows.

- **One port.** Everything, including parallel streams and concurrent transfers, uses a single
  port number (TCP, and UDP for QUIC).
- **Authenticated.** By a shared token that is never sent over the network, or by mutual TLS.
- **Resumable.** An interrupted upload or download continues where it stopped, after re-verifying
  the data already there.
- **Verified.** Files appear under their final name only after their hash has been checked.
- **Incremental.** Files the server already has are skipped.

Version 0.2 is not compatible with 0.1; upgrade servers and clients together.

## Quick start

```bash
cargo build --release   # target/release/shift
```

On the server, the first start creates `config.toml` with a random `auth_token`. Open port 8080,
for UDP as well if you want QUIC.

```bash
shift server
```

On the client, supply the same token and copy files:

```bash
export SHIFT_AUTH_TOKEN=<token from the server's config.toml>
shift backup.tar server.example.com:/backups/
shift server.example.com:/backups/backup.tar ./
```

**This default mode is authenticated but not encrypted.** The simplest way to encrypt is to pin the
certificate fingerprint that the server prints when it starts:

```bash
shift --pin 3f1c...e9 backup.tar server.example.com:/backups/
```

For certificates on both sides, generate a set and give clients `ca.pem`, `client.pem` and
`client-key.pem`. No token is needed then, and the server refuses anyone without a certificate.

```bash
shift tls-keygen ./tls-certs --san server.example.com --san 203.0.113.7
shift server --tls
shift --tls backup.tar server.example.com:/backups/
```

See [SECURITY.md](SECURITY.md) for what each mode does and does not protect against.

## Usage

```
shift [OPTIONS] SOURCE... HOST[:PORT]:/PATH     upload
shift [OPTIONS] HOST[:PORT]:/PATH DEST          download one file
```

- Remote paths are relative to the server's `output_directory`; `/` is that directory. Nothing
  outside can be reached.
- `shift a.bin host:/x` creates the file `x`; `shift a.bin host:/x/` creates `x/a.bin`.
- `shift -r dir host:/` creates `dir/...`; `shift -r dir/ host:/` copies the contents, as with rsync.
- IPv6 addresses need brackets: `[2001:db8::1]:8080:/file`.
- A `user@` prefix is accepted and ignored.
- The exit status is 0 only if every file was transferred or skipped as unchanged.

| Option | |
|---|---|
| `-r`, `--recursive` | Send directories |
| `--force` | Send files even if the server already has them |
| `--streams N` | Fix the number of parallel streams (default: automatic) |
| `--stats`, `--json` | Statistics for each file, as text on stderr or JSON on stdout |
| `--pin FINGERPRINT` | Encrypt; accept only this server certificate |
| `--tls`, `--tls-dir DIR` | Mutual TLS, with certificates from `DIR` (default `$TLS_CERT_DIR` or `./tls-certs`) |
| `--insecure` | Encrypt without verifying the certificate. For testing |
| `--tcp` | Use TLS over TCP rather than trying QUIC first. Faster on fast networks |
| `-c`, `--config FILE` | Configuration file (default `./config.toml`) |

QUIC is used only in the encrypted modes. If UDP is blocked, shift falls back to TLS over TCP with
the same verification.

## Configuration

[`config.toml`](config.toml) lists every setting with its default. Unknown keys cause a warning.
`SHIFT_AUTH_TOKEN` overrides the token in the file.

The server refuses to start without a token (unless it uses `--tls`), or with the
`shift_default_token` of older sample configurations. `--allow-default-token` permits the latter for
local development.

## Performance

Uploads of random data, median of 3 runs, in MiB/s:

| | Loopback, 1 GiB | Emulated WAN, 64 MiB |
|---|---:|---:|
| shift (plaintext) | 1068 | 18 |
| shift, TLS over TCP | 1033 | 17 |
| shift, QUIC | 380 | 17 |
| scp | 495 | 2 |
| rsync over ssh | 521 | 2 |
| rclone over sftp | 313 | 2 |

The WAN has a 40 ms round trip, 0.1% packet loss and 200 Mbit/s, with TCP CUBIC. With TCP BBR the
others reach 13-14 MiB/s. [docs/BENCHMARKS.md](docs/BENCHMARKS.md) has the commands, CPU and memory
use, and caveats.

## Development

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
cargo audit
cargo bench
```

- `tests/transfer.rs`: transfers over every transport, resume, reconnection, limits
- `tests/security.rs`: authentication, path traversal, malformed input, TLS verification
- `tests/cli.rs`: the binary, including resuming after the server is killed

[docs/PROTOCOL.md](docs/PROTOCOL.md) describes the protocol, [docs/ROADMAP.md](docs/ROADMAP.md) what
is missing.

## License

MIT
