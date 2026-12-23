# Protocol, version 2

Implemented in `src/transfer/`.

## Connections

The server uses one TCP port. It looks at the first byte: a TLS
handshake is answered with TLS, anything else is treated as plaintext, which servers refuse
unless `security.allow_plaintext` is set.

A *stream* is a TCP connection or a TLS connection. Both behave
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
| `PUSH` path, size u64, flags u8, blake3 [32], mtime u64, mode u16 | `PUSH_SKIP`, or `PUSH_READY` transfer_id [16], has_partial u8, old_size u64 |
| `SIGN` average u64 | `SIGNATURE` (length u32, blake3 [32])* repeatedly, then `SIGNATURE_END` |
| `COPY` (new_offset u64, old_offset u64, length u64)* | `COPY_OK` |
| `VERIFY` (start u64, end u64, blake3 [32])* | `VERIFY_RESULT` one byte per range |
| `FINISH` blake3 [32] | `FINISH_OK` or `HASH_MISMATCH` |
| `PULL` path, flags u8, size u64, blake3 [32] | `PULL_SKIP`, or `PULL_INFO` transfer_id [16], size u64, mtime u64, mode u16 |
| `REQUEST` start u64, end u64 | `DATA`* covering the range in order |
| `PULL_DONE` | `PULL_DONE` blake3 [32] |
| `MANIFEST` (path, size u64, blake3 [32])* | `MANIFEST_RESULT` one byte per file |
| `PUT` path, blake3 [32], mtime u64, mode u16, content | `PUT_OK` |
| `GET` path | `GET_FILE` blake3 [32], mtime u64, mode u16, content; or `GET_TOO_LARGE` |
| `LIST` path, recursive u8 | `LIST_ENTRIES` (path, is_dir u8, size u64)* repeatedly, then `LIST_END` skipped u64 |
| `END` (data streams) | `END` once everything received is written (push only) |

Any request may be answered with `ERROR` and a message. The server sends `KEEPALIVE` while it hashes.

`DATA` is `flags u8 (1 = LZ4) | offset u64 | raw_len u32 | bytes`. It must lie entirely within the
announced file (push) or the requested range (pull). A compressed chunk that inflates to anything
but `raw_len` bytes is an error, and decompression stops as soon as it exceeds that.

`PUSH` flag 1 asks the server to compare the hash with the file it has. `PULL` flag 1 allows
compression; flag 2 says that size and hash describe the client's copy, for the same comparison.

`mtime` is in nanoseconds since 1970, `mode` holds Unix permission bits, and 0 means unknown for
both. The receiver drops write permission for group and others. Partial files are private to the
receiving user.

`PUT` and `GET` carry files of up to 512 KiB whole. The client sends up to 64 of them, or 1 MiB,
before reading the replies, and does so on up to eight sessions at once.

Names in `LIST_ENTRIES` are relative to the listed path. The client confines them to its destination
directory by the same rules the server applies to requests.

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

## Changed files

If the receiver has an older version of a file, and both versions have at least 1 MiB, the client
compares them. It does so if the round trip takes 2 ms or more, or with `--delta`.

Both sides cut their version into chunks of 64 KiB to 1 MiB on average. A chunk ends where a rolling
hash of the last 64 bytes has its top bits zero, so boundaries move along with the content. `SIGN`
asks the server for the lengths and hashes of its chunks. For a push, the client then has the server
copy known chunks from the old version to the partial file with `COPY`; for a pull, it copies them
itself. What is left is transferred as ranges. If less than an eighth can be reused, the file is
sent as usual.

`old_size` is 0 if there is no older version, or if clients may not read from the server. The old
version stays in place until the new one is verified. Such a transfer is not checkpointed: after an
interruption, the comparison starts over.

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
