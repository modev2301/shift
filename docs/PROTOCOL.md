# Protocol, version 2

Implemented in `src/transfer/`. Not compatible with version 1 (shift 0.1), which had no
authentication.

## Connections

The server uses one port, for TCP and UDP (QUIC). On TCP it looks at the first byte: a TLS
handshake is answered with TLS, anything else is treated as plaintext, which servers running with
`--tls` refuse.

A *stream* is a TCP connection, a TLS connection, or one bidirectional QUIC stream. All behave
identically from here on. A client opens one **control** stream per session, which carries any
number of requests in sequence, and **data** streams for large files.

## Handshake

Every stream, control or data, starts with:

```
client: "SHFT" | version u8 | role u8 (0 control, 1 data) | client_nonce [32]
server: "SHFT" | version u8 | method u8 (0 mTLS, 1 token) | server_nonce [32]
client: proof [32] | transfer_id [16]         (zeroes for control)
server: status u8 (0 = accepted) | proof [32]
```

`proof = HMAC-SHA256(token, label | role | transfer_id | client_nonce | server_nonce | binding)`,
with a different label for each side. `binding` is 32 bytes exported from the TLS session (zeroes
in plaintext), so a proof cannot be relayed between two sessions. Verification is constant-time.
The client accepts method 0 only if it verified the server against its own CA.

The server reads fixed-size messages only and allocates nothing until this succeeds. It allows ten
seconds.

## Frames

`type u8 | length u32 | payload`, little-endian. Control frames are limited to 1 MiB, data frames to
8 MiB plus a 13-byte header. Lengths are checked before allocating. Strings are `length u16 | UTF-8`.

| Request | Reply |
|---|---|
| `PUSH` path, size u64, flags u8, blake3 [32] | `PUSH_SKIP`, or `PUSH_READY` transfer_id [16], has_partial u8 |
| `VERIFY` (start u64, end u64, blake3 [32])* | `VERIFY_RESULT` one byte per range |
| `FINISH` blake3 [32] | `FINISH_OK` or `HASH_MISMATCH` |
| `PULL` path, compress u8 | `PULL_INFO` transfer_id [16], size u64, mtime u64 |
| `REQUEST` start u64, end u64 | `DATA`* covering the range in order |
| `PULL_DONE` | `PULL_DONE` blake3 [32] |
| `MANIFEST` (path, size u64, blake3 [32])* | `MANIFEST_RESULT` one byte per file |
| `END` (data streams) | `END` once everything received is written (push only) |

Any request may be answered with `ERROR` and a message. The server sends `KEEPALIVE` while it hashes.

`DATA` is `flags u8 (1 = LZ4) | offset u64 | raw_len u32 | bytes`. It must lie entirely within the
announced file (push) or the requested range (pull). A compressed chunk that inflates to anything
but `raw_len` bytes is an error, and decompression stops as soon as it exceeds that.

Files of up to 8 MiB, and everything with `--streams 1`, travel on the control stream itself.
Otherwise data streams name the transfer by its random id and can be opened at any time while the
control stream is working on it.

## Ranges and scheduling

Files are split into ranges of 8 MiB, or larger ones if that would exceed 4096 ranges. The split
depends only on the file size.

Client workers each own a data stream and take ranges from a shared queue. When a stream fails, or
makes no progress for 60 seconds, all ranges sent on it that the server has not confirmed go back
to the queue and a new stream is opened. The transfer fails after seven consecutive failures
without a completed range.

Without `--streams`, a transfer starts with 4 to 16 streams depending on size (at most 8 if the
round trip exceeds 60 ms) and adds half as many again every two seconds, up to four times the
initial number, as long as that raises throughput by 5%.

## Integrity

A file is identified by the plain BLAKE3 hash of its content, however it was transferred. The
receiver writes to `NAME.shift.part`, syncs it, hashes the file as stored, and renames it to its
final name only if the hash equals the sender's. The transfer is sealed before hashing, so no
delayed write can alter a verified file.

## Resume

The client records completed ranges and their hashes in `FILE.shift_checkpoint` next to the local
file. The checkpoint is discarded if the source's size or modification time changed. On the next
attempt the receiver re-hashes the recorded ranges in its partial file, and only those that match
are skipped. The whole-file hash is verified as always.
