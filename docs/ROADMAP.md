# Shift roadmap

Status of the original focus areas, then what remains.

## Done

- **Persistent connections (was: "avoid N parallel TCP connections per file").**
  Each transport worker now opens **one warm TCP connection and reuses it for every
  range it handles** (reconnecting only on error, half-closing when the queue drains).
  Combined with the network-driven stream count below, a transfer uses the metadata
  port plus a handful of data ports — on a single-bottleneck link typically **one**
  data connection — instead of one short-lived connection per range. The alternative
  frame-multiplexing scaffold (`use_tcp_multiplexed`) was removed: it duplicated the
  data plane with a weaker protocol (no framing/compression/verification reuse) and
  warm per-stream connections achieve the same firewall footprint.

- **Network-driven stream count.** The coordinator *starts* at the bandwidth-delay-product
  estimate from the in-handshake probe (allowed to be 1 on a saturated link) and the
  adaptive scale-up adds streams only when doing so raises measured throughput,
  disabling itself when it doesn't. File size no longer decides parallelism;
  `--streams N` still forces exactly N.

- **Directory manifest (skip-unchanged in one round-trip).** Client sends `MANIFEST`
  (paths, sizes, BLAKE3), server replies `MANIFEST_ACK` with a need/have byte per
  file. Negotiated via a feature bit in the capability handshake's reserved bytes.
  (This was silently dead for a while — `negotiate()` zeroed the reserved feature
  bits, so both sides always concluded the other lacked support; fixed by AND-ing the
  feature bytes, and now covered by `test_loopback_manifest_skip`.)

- **Transport selection.** TCP is the default; QUIC is explicit opt-in via `--quic`.
  The earlier probe-based auto-selection was removed after it mis-measured a fresh
  TCP flow (cold-start under-read) and picked a transport ~10x slower on a real WAN
  path. A noisy one-shot probe is not a safe basis for the default; "never slower
  than scp" is better served by defaulting to TCP with warm connections.

- **Pull (download) mode.** `shift user@host:/path ./` reuses the range/stream data
  plane in reverse; whole-file BLAKE3 verified on receipt. TCP only.

- **FEC auto-trigger.** Wired to loss-like signals when built with `--features fec`:
  worker stalls, sudden throughput drop (`BandwidthEstimator::sudden_drop()`), and on
  QUIC the connection's loss stats via `StreamOpener::loss_stats()`.

## Remaining

1. **Per-range verification to remove the finish stall.** The receiver re-hashes the
   whole file before `HASH_OK` while the sender waits. The sender already computes
   each range's BLAKE3 during the send read; if the receiver hashed ranges as they
   arrive and compared incrementally, the end-of-transfer whole-file hash on both
   sides could go away. Protocol change (new capability bit).

2. **Size+mtime pre-check before hashing for `--update`.** A brand-new file is
   currently fully hashed client-side just to learn the server never had it. Asking
   with (size, mtime) first and hashing only when the server has a candidate would
   remove most of the remaining start latency.

3. **Pull over TLS/QUIC.** Pull is plain TCP today; push supports both.

4. **True single-port TCP.** Fold the data plane onto the metadata connection for a
   literal one-port mode (QUIC already offers one UDP port). Only worth doing with
   real framing shared with the existing range protocol — not a second wire format.

5. **FEC thresholds.** Make the sudden-drop threshold and stall interval count
   configurable so FEC triggers earlier on very lossy links.
