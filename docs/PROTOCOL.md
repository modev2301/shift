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

Over TLS, `binding` alone makes every session unique, so zeroes take the place of `server_nonce` in
the proof. The client then sends its proof along with its first message, which saves a round trip.
In plaintext, the client has to wait for `server_nonce`, without which its proof could be replayed.

The server reads fixed-size messages only and allocates nothing until this succeeds. It allows ten
seconds.

## Frames

`type u8 | length u32 | payload`, little-endian. Control frames are limited to 1 MiB, data frames to
8 MiB plus a 13-byte header. Lengths are checked before allocating. Strings are `length u16 | UTF-8`.

| Request | Reply |
|---|---|
| `PUSH` path, size u64, flags u8, blake3 [32], mtime u64, mode u16 | `PUSH_SKIP`, `PUSH_COMPARE`, or `PUSH_READY` transfer_id [16], has_partial u8, old_size u64 |
| `COPY` (new_offset u64, old_offset u64, length u64)* | none |
| `VERIFY` (start u64, end u64, blake3 [32])* | `VERIFY_RESULT` one byte per range |
| `FINISH` blake3 [32] | `FINISH_OK` or `HASH_MISMATCH` |
| `PULL` path, flags u8, size u64, mtime u64, blake3 [32] | `PULL_SKIP`, `PULL_COMPARE`, or `PULL_INFO` transfer_id [16], size u64, mtime u64, mode u16, signature_follows u8 |
| `REQUEST` start u64, end u64 | `DATA`* covering the range in order |
| `PULL_DONE` | `PULL_DONE` blake3 [32] |
| `MANIFEST` (path, size u64, blake3 [32])* | `MANIFEST_RESULT` one byte per file |
| `PUT` more u8, path, blake3 [32], mtime u64, mode u16, content | `PUT_OK` |
| `GET` more u8, path | `GET_FILE` blake3 [32], mtime u64, mode u16, content; or `GET_TOO_LARGE` |
| `QUICK_CHECK` (path, size u64, mtime u64)* | `QUICK_CHECK_RESULT` one byte per file |
| `LIST` path, recursive u8 | `LIST_ENTRIES` (path, is_dir u8, size u64, mtime u64)* repeatedly, then `LIST_END` skipped u64 |
| `END` (data streams) | `END` once everything received is written (push only) |

Any request may be answered with `ERROR` and a message. The server sends `KEEPALIVE` while it hashes.

`DATA` is `flags u8 (1 = LZ4) | offset u64 | raw_len u32 | bytes`. It must lie entirely within the
announced file (push) or the requested range (pull). A compressed chunk that inflates to anything
but `raw_len` bytes is an error, and decompression stops as soon as it exceeds that.

Flags of `PUSH` and `PULL`:

| Flag | |
|---:|---|
| 1 | Compare `blake3` with the file on the server. If identical, answer `*_SKIP` |
| 2 | Compare size and mtime. If both are the same, answer `*_SKIP`; if only the size is, `*_COMPARE`, and the client repeats its request with the hash |
| 4 | With 2: answer `*_COMPARE` even if the mtime is the same |
| 8 | Follow up with the signature of the file on the server, see [Changed files](#changed-files) |
| 16 | `PULL` only: data may be compressed |

`mtime` is in nanoseconds since 1970, `mode` holds Unix permission bits, and 0 means unknown for
both. The receiver drops write permission for group and others. Partial files are private to the
receiving user.

`PUT` and `GET` carry files of up to 512 KiB whole. The client sends up to 64 of them, or 1 MiB,
before reading the replies, and does so on up to eight sessions at once. `more` = 1 announces
another one. The server may wait for it and process them together, so that the file system can write
them to disk together.

`QUICK_CHECK` compares many files at once: 1 means same size and mtime, 2 same size only, 0 neither.
A server that clients may not read from answers 0 instead of 2, and never sends `*_COMPARE` or a
signature.

Names in `LIST_ENTRIES` are relative to the listed path. The client confines them to its destination
directory by the same rules the server applies to requests.

Files of up to 8 MiB, and everything with `--streams 1`, travel on the control stream itself.
Otherwise data streams name the transfer by its random id and can be opened at any time while the
control stream is working on it.

## Ranges and scheduling

Files are split into ranges of 8 MiB, or a larger power of two if that would exceed 4096 ranges. The split
depends only on the file size.

Client workers each own a data stream and take ranges from a shared queue. When a stream fails, or
makes no progress for 60 seconds, all ranges sent on it that the server has not confirmed go back
to the queue and a new stream is opened. The transfer fails after seven consecutive failures
without a completed range.

Without `--streams`, a transfer starts with 4 to 16 streams depending on size (at most 8 if the
round trip exceeds 60 ms) and adds half as many again every two seconds, up to four times the
initial number, as long as that raises throughput by 5%.

## Changed files

If the receiver has an older version of a file, and both versions have at least 1 MiB, only what
differs is sent.

The server's version is divided into blocks of 64 KiB, or larger ones (up to 1 MiB) in files over
2 GiB. The server describes each in `SIGNATURE` frames, right after `PUSH_READY` or `PULL_INFO`:
a rolling hash of its first 64 bytes (u32) and 12 bytes of its BLAKE3 hash. The client searches its
own version for these blocks. Behind a block that was found, it expects the next one, and only has to
compare one hash if that is so. Only where this fails does it move forward byte by byte, using the
rolling hash, until it finds a block again. Blocks are thus also found where data was inserted,
removed or moved.

For a push, the server then copies the known blocks to the partial file as told by `COPY`, while the
client already sends the rest. For a pull, the client copies them itself. If less than an eighth can
be reused, the file is sent as usual.

`old_size` is 0 if no signature follows. The old version stays in place until the new one is
verified. Such a transfer is not checkpointed: after an interruption, the comparison starts over.

## Integrity

A file is identified by the plain BLAKE3 hash of its content, however it was transferred. The
receiver writes to `NAME.shift.part`, reads the data back, syncs it, and gives the file its final
name only if the hash of what it read equals the sender's.

BLAKE3 is a tree of hashes, and ranges are chosen to be subtrees of it. Each side therefore hashes
every range just once, the sender while sending and the receiver right after writing it, and
combines the results at the end. Any later write to a range invalidates its hash, so that it is read
again. Before that, the transfer is sealed, so no delayed write can alter a verified file. If the
source's size or mtime changed during the transfer, the sender hashes it again in full, which exposes
a mixture of two versions.

## Resume

The client records completed ranges and their hashes in `FILE.shift_checkpoint` next to the local
file. The checkpoint is discarded if the source's size or modification time changed. On the next
attempt the receiver re-hashes the recorded ranges in its partial file, and only those that match
are skipped. The whole-file hash is verified as always.
