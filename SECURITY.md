# Security

Report vulnerabilities privately through
[GitHub security advisories](https://github.com/modev2301/shift/security/advisories/new), not in
public issues.

## What is protected

| Mode | Client authenticated by | Server authenticated by | Encrypted |
|---|---|---|---|
| default | token | token | yes |
| `--pin FINGERPRINT` | token | pinned certificate and token | yes |
| `--tls` (mutual TLS) | certificate | certificate (CA and host name) | yes |
| `--plaintext` (servers refuse it by default) | token | token | **no** |

- **Every operation requires authentication.** Nothing but a fixed-size handshake is processed
  before. The server does not start without a token or `--tls`, nor with the public default token
  (except with `--allow-default-token`).
- **The token is never transmitted.** Both sides prove knowledge of it with an HMAC over fresh
  nonces and a value exported from the TLS session.
- **Interception is detected without certificates.** By default the client does not check the
  server's certificate. Someone in the middle has a different TLS session with each side, so a proof
  made for one is useless in the other, and the connection ends before any request is sent. This is
  as strong as the token; see below.
- **No silent downgrade.** Client and server never fall back to plaintext.
- **Paths are confined to the server's directory.** Absolute paths, `..`, NUL bytes, and symlinks
  that lead outside are refused, for reading and writing alike. Clients apply the same rules to file
  names a server sends them.
- **Resource use is bounded.** Lengths are checked before allocation, decompression stops at the
  declared size, and sessions are limited per address and in total.
- **Private keys** are written with mode `0600` on Unix.

## What is not protected

- **Files changed without a trace.** Shift takes files of the same size and modification time for
  identical, as rsync does. Someone who can alter a file on either side and restore its modification
  time can hide that from it. `--checksum` compares the content.
- **Weak tokens.** Someone who impersonates the server, or connects to it, cannot get the token, but
  an impersonator receives a proof against which to test guesses offline. The generated token has
  far too much entropy for that. A password someone made up may not. `--pin` and `--tls` prevent it.
- **`--plaintext`** is not confidential, and not safe from active attackers: they could take over an
  authenticated connection and alter its data. Eavesdroppers can test guesses for the token too.
- **Tokens saved by `shift login`** are stored unencrypted, in a file only the user can read
  (`credentials.toml` in shift's state directory; on Windows, protected by the profile directory).
- **All clients are equal.** Anyone with the token or a client certificate can read, overwrite and
  add any file below the server's directory. `server.access` can make the server read-only or
  write-only, for everyone. There are no per-user rights, and no revocation other than changing the
  token or regenerating all certificates. A write-only server still tells clients whether a file
  exists that has the name and hash, or the name, size and modification time, they supply.
- **Local users of the server machine.** Someone who can already write to the served directory could
  exchange a directory for a symlink between check and use.
- **Denial of service.** An authenticated client can fill the disk; set `max_file_size` and use a
  dedicated file system or quota. Limits on unauthenticated connections protect memory, not
  bandwidth.
- **Files at rest** are stored as they are.

shift has not had an independent security audit.

## Supported versions

Only the latest release.
