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
| shift --tcp (plaintext) | 1068 | 0.96 | 2.54 | 29 |
| shift --tls --tcp | 1033 | 0.99 | 2.70 | 30 |
| shift --tls (QUIC) | 380 | 2.70 | 6.03 | 131 |
| scp | 495 | 2.07 | 4.36 | 17 |
| rsync (ssh) | 521 | 1.97 | 4.36 | 17 |
| rclone (sftp) | 313 | 3.28 | 6.09 | 68 |
| iperf3 -P 1 (network only) | 2212 | | | |
| iperf3 -P 8 (network only) | 10455 | | | |

## Emulated WAN

40 ms round trip, 0.1% packet loss each way, 200 Mbit/s (at most 23.8 MiB/s), with TCP using CUBIC,
the usual Linux default.

```bash
sudo python3 scripts/benchmark.py --size-mib 64 --runs 3 --delay-ms 20 --loss 0.001 --mbit 200
```

| Tool | MiB/s | seconds | CPU s | peak RSS MiB |
|---|---:|---:|---:|---:|
| shift --tcp (plaintext) | 18 | 3.66 | 0.31 | 17 |
| shift --tls --tcp | 17 | 3.71 | 0.37 | 19 |
| shift --tls (QUIC) | 17 | 3.69 | 1.94 | 80 |
| scp | 2 | 34.49 | 0.97 | 17 |
| rsync (ssh) | 2 | 39.43 | 1.00 | 17 |
| rclone (sftp) | 2 | 37.58 | 1.41 | 60 |
| iperf3 -P 1 (network only) | 4.89 | | | |
| iperf3 -P 8 (network only) | 15.4 | | | |

The kernel used here lacks `tc netem`, so the link was emulated by
[`scripts/wan_emulator.py`](../scripts/wan_emulator.py), which passes real packets between two
network namespaces. Loss is random and independent for each packet, which is harsh on a single
CUBIC stream.

**The advantage depends on congestion control.** With TCP BBR (`--cc bbr`) a single stream already
nearly fills this link. An earlier run of the same scenario (2 runs) then gave 17-18 MiB/s for shift
over TCP and 13-14 MiB/s for scp, rsync and rclone.

## QUIC or TCP?

QUIC streams share one congestion window, so shift uses BBR for QUIC; with quinn's default, CUBIC,
the WAN transfer above ran at 2 MiB/s. Quinn labels its BBR experimental. With BBR, QUIC keeps up
with TLS over TCP on lossy links, but it uses several times the CPU and is slower on fast networks.
Use `--tcp` there.
