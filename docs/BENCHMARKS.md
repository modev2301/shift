# Benchmarks

Measured with [`scripts/benchmark.py`](../scripts/benchmark.py) on a Linux VM with 4 CPUs. Client
and server share those CPUs. Files are in memory (`/dev/shm`), so storage is not measured, and hold
random data, so compression helps nobody. CPU is client plus server. RSS is the largest single
process.

Shift hashes the whole file on both sides (BLAKE3) and publishes it atomically. scp does neither.
rsync runs with `-W` (no delta algorithm).

No physical LAN or WAN was measured, and only uploads were.

## Loopback

```bash
cargo build --release
python3 scripts/benchmark.py --size-mib 1024 --runs 3
```

| Tool | MiB/s | seconds | CPU s | peak RSS MiB |
|---|---:|---:|---:|---:|
| shift (plaintext) | 1117 | 0.92 | 2.45 | 29 |
| shift --tls | 1059 | 0.97 | 2.81 | 31 |
| scp | 435 | 2.35 | 4.71 | 18 |
| rsync (ssh) | 448 | 2.28 | 5.00 | 18 |
| rclone (sftp) | 291 | 3.52 | 6.77 | 69 |
| iperf3 -P 1 (network only) | 2379 | | | |
| iperf3 -P 8 (network only) | 12218 | | | |

## Emulated WAN

40 ms round trip, 0.1% packet loss each way, 200 Mbit/s (at most 23.8 MiB/s).

```bash
sudo python3 scripts/benchmark.py --size-mib 64 --runs 3 --delay-ms 20 --loss 0.001 --mbit 200
```

**Congestion control matters more than the tool here.** On Linux, shift asks the kernel for BBR on
every connection that is not loopback. The other tools use the system default, usually CUBIC, which
the benchmark selects for them. The kernel may refuse BBR (not available, or not listed in
`net.ipv4.tcp_allowed_congestion_control`), and other operating systems do not offer it this way.
Shift then uses the system default as well. That case was measured with a build that asks for CUBIC.

| Tool | Congestion control | MiB/s | seconds | CPU s | peak RSS MiB |
|---|---|---:|---:|---:|---:|
| shift (plaintext) | BBR | 18 | 3.62 | 0.28 | 18 |
| shift --tls | BBR | 18 | 3.62 | 0.38 | 18 |
| shift (plaintext) | CUBIC | 5 | 11.70 | 0.47 | 17 |
| shift --tls | CUBIC | 6 | 11.54 | 0.65 | 17 |
| scp | CUBIC | 2 | 34.49 | 0.97 | 17 |
| rsync (ssh) | CUBIC | 2 | 39.43 | 1.00 | 17 |
| rclone (sftp) | CUBIC | 2 | 37.58 | 1.41 | 60 |
| iperf3 -P 1 (network only) | CUBIC | 4.89 | | | |
| iperf3 -P 8 (network only) | CUBIC | 15.4 | | | |

- With BBR for everyone (2 runs), scp, rsync and rclone reached 13-14 MiB/s.
- Larger files use more parallel streams, which helps CUBIC: with 256 MiB, `shift --tls` reached
  16 MiB/s with CUBIC and 21 MiB/s with BBR (3 runs each).
- Heavy loss is hard on CUBIC even so: at 100 ms round trip, 1% loss and 100 Mbit/s, 64 MiB ran at
  1 MiB/s, compared with 7 MiB/s with BBR (1 run each).

For long or lossy links, make BBR available on the machine that sends the data:

```bash
sudo modprobe tcp_bbr
sudo sysctl net.ipv4.tcp_allowed_congestion_control="reno cubic bbr"
```

The kernel used here lacks `tc netem`, so the link was emulated by
[`scripts/wan_emulator.py`](../scripts/wan_emulator.py), which passes real packets between two
network namespaces. Loss is random and independent for each packet, which is harsh on CUBIC.

## Why there is no QUIC

A QUIC transport was tried and removed. All its streams share one congestion window, so with CUBIC
the 64 MiB transfer above ran at 2 MiB/s. With the QUIC library's experimental BBR it matched TCP
with BBR, and beat TCP with CUBIC. But 256 MiB uploads over the same link lost their connection in 5
of 5 runs (cause not investigated), it was almost three times slower on loopback, and it used
several times the CPU.
