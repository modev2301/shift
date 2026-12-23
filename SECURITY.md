# Security

Report vulnerabilities privately through
[GitHub security advisories](https://github.com/modev2301/shift/security/advisories/new), not in
public issues.

## What is protected

| Mode | Client authenticated by | Server authenticated by | Encrypted |
|---|---|---|---|
| default | token | token | **no** |
| `--pin FINGERPRINT` | token | pinned certificate and token | yes |
| `--tls` (mutual TLS) | certificate | certificate (CA and host name) | yes |
| `--insecure` | token | token only | yes |

- **Every operation requires authentication.** Nothing but a fixed-size handshake is processed
  before. The server does not start without a token or `--tls`, nor with the public default token
  (except with `--allow-default-token`).
- **The token is never transmitted.** Both sides prove knowledge of it with an HMAC over fresh
  nonces, bound to the TLS session if there is one.
- **No silent downgrade.** If TLS was requested and cannot be set up, both client and server exit
  with an error, never falling back to plaintext. A server running with `--tls` refuses plaintext.
- **Paths are confined to the server's directory.** Absolute paths, `..`, NUL bytes, and symlinks
  that lead outside are refused, for reading and writing alike. Clients apply the same rules to file
  names a server sends them.
- **Resource use is bounded.** Lengths are checked before allocation, decompression stops at the
  declared size, and sessions are limited per address and in total.
- **Private keys** are written with mode `0600` on Unix.

## What is not protected

- **The default mode is not confidential, and not safe from active attackers.** Anyone on the path
  can read the files, and could take over an authenticated connection and alter its data. The
  handshake also lets them test guesses for the token offline: use a long random one, such as the
  one generated on first start. Use `--pin` or `--tls` on any network you do not trust.
- **`--insecure`** encrypts but skips the certificate check. An interceptor who does not know the
  token cannot complete the handshake; the protection is then only as good as the token.
- **All clients are equal.** Anyone with the token or a client certificate can read, overwrite and
  add any file below the server's directory. `server.access` can make the server read-only or
  write-only, for everyone. There are no per-user rights, and no revocation other than changing the
  token or regenerating all certificates. A write-only server still tells clients whether a file with
  a hash they supply exists.
- **Local users of the server machine.** Someone who can already write to the served directory could
  exchange a directory for a symlink between check and use.
- **Denial of service.** An authenticated client can fill the disk; set `max_file_size` and use a
  dedicated file system or quota. Limits on unauthenticated connections protect memory, not
  bandwidth.
- **Files at rest** are stored as they are.

shift has not had an independent security audit.

## Supported versions

Only the latest release.
