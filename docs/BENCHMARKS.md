# Benchmarks

Measured with [`scripts/benchmark.py`](../scripts/benchmark.py) on a Linux VM with 4 CPUs, which
client and server share. Unless noted, files are in memory (`/dev/shm`), so storage is not measured,
and every number is the median of 3 runs. Files hold random data, so compression helps nobody. CPU is
the time of client plus server. RSS is the largest single process. All tools run with their
defaults, except that rsync keeps modification times (`-t`) and sends new files whole (`-W`).

Repeated runs of the same case differ by 10 to 20%. No physical network was measured.

Shift does more than the others: it hashes every file on both sides, reads it back after writing, and
syncs it to disk before giving it its name.

## Loopback

Seconds, with CPU seconds in parentheses:

| | shift | shift --plaintext | rsync (ssh) | scp | rclone (sftp) |
|---|---:|---:|---:|---:|---:|
| Upload 1 GiB | **0.79** (2.6) | 0.49 (1.7) | 2.46 (5.6) | 1.94 (4.1) | 3.46 (7.0) |
| Download 1 GiB | **0.65** (2.2) | 0.54 (1.8) | 2.46 (5.7) | 2.25 (4.9) | 3.41 (8.2) |
| Upload 5,000 files of 16 KiB | **0.20** (0.5) | 0.19 (0.5) | 0.55 (0.8) | 3.06 (2.9) | 7.37 (24) |
| Download 5,000 files of 16 KiB | **0.22** (0.5) | 0.15 (0.4) | 0.41 (0.6) | 3.14 (2.9) | 8.11 (26) |
| Upload the same 5,000, unchanged | **0.07** (0.1) | 0.04 (0.1) | 0.24 (0.1) | 3.76 (3.4) | 0.19 (0.2) |
| Download the same 5,000, unchanged | **0.05** (0.1) | 0.03 (0.0) | 0.23 (0.1) | 2.91 (2.6) | 0.19 (0.2) |
| Upload an edited 1 GiB file | **0.88** (2.8) | 0.94 (3.2) | 1.18 (**1.4**) | 2.45 (5.1) | 3.45 (6.6) |
| Download an edited 1 GiB file | **1.06** (3.2) | 0.93 (3.0) | 1.19 (**1.4**) | 2.26 (4.7) | 3.56 (8.9) |

*Edited* means that the destination has a version from before about 10 single bytes were changed and
100 kB inserted in the middle. Here shift needs twice the CPU time of rsync, for the extra hashing and
reading described above. On loopback, sending the whole file would be faster still.

Peak memory: 25-45 MiB for shift, 18 MiB for rsync and scp, 50-115 MiB for rclone.

The statically linked Linux binary that the release workflow builds (musl) was about 15% slower than
these when last measured.

## Small files on a disk

3,000 files of 16 KiB on ext4, on the VM's virtual disk. Encrypted, 7 runs (rsync: 5), repeated three
times:

| | Upload: seconds | CPU s | Download: seconds | CPU s |
|---|---:|---:|---:|---:|
| shift | 0.38-0.46 | 0.9-1.1 | 0.36-0.40 | 0.7-0.8 |
| rsync (ssh) | 0.45-0.48 | 0.5-0.6 | 0.38-0.40 | 0.5 |
| rsync --fsync (ssh), 1 x 3 runs | 2.14 | 1.9 | 2.08 | 1.6 |

This is a tie in time, and rsync uses less CPU. But by default rsync leaves the files in the page
cache, where a power failure can destroy them. When asked to sync them as shift does, it takes five
times as long as shift, which syncs them in batches. Other runs of shift took up to 0.62 s.

## Emulated WAN

40 ms round trip, 0.1% packet loss each way, 200 Mbit/s (at most 23.8 MiB/s). Seconds, encrypted:

| | shift | rsync, BBR | rsync, CUBIC |
|---|---:|---:|---:|
| Upload 64 MiB | **3.60** | 4.82 | 45.05 |
| Upload 1,000 files of 16 KiB | **1.26** | 2.06 | 3.45 |
| Download 1,000 files of 16 KiB | **1.29** | | 3.73 |
| Upload 2,000 unchanged files | **0.30** | 0.94 | 0.97 |
| Download 2,000 unchanged files | **0.27** | | 0.98 |
| Upload an edited 64 MiB file | **0.54** | | 1.21 |
| Download an edited 64 MiB file | **0.59** | | 1.24 |
| Upload an edited 512 MiB file | **0.82** | 1.65 | 1.51 |
| Download an edited 512 MiB file | **0.90** | | 1.61 |

**Congestion control matters more than the tool for large files.** On Linux, shift asks the kernel
for BBR on every connection that is not loopback. The other tools use the system default, usually
CUBIC. The kernel may refuse BBR (not available, or not listed in
`net.ipv4.tcp_allowed_congestion_control`), and other operating systems do not offer it this way.
Shift then uses the system default as well. An earlier version, built to ask for CUBIC, took 11.5 s
for the 64 MiB and 1.65 s for the 1,000 files.

The other tools, measured with that earlier version and CUBIC: 64 MiB took scp 34 s and rclone 38 s;
1,000 files took scp 170 s and rclone 88 s (1 run each; more parallel transfers than its default of
four would help rclone).

For long or lossy links, make BBR available on the machine that sends the data:

```bash
sudo modprobe tcp_bbr
sudo sysctl net.ipv4.tcp_allowed_congestion_control="reno cubic bbr"
```

The kernel used here lacks `tc netem`, so the link was emulated by
[`scripts/wan_emulator.py`](../scripts/wan_emulator.py), which passes real packets between two
network namespaces. Loss is random and independent for each packet, which is harsh on CUBIC.

## Reproducing this

```bash
cargo build --release
python3 scripts/benchmark.py --size-mib 1024
python3 scripts/benchmark.py --files 5000
python3 scripts/benchmark.py --files 5000 --unchanged
python3 scripts/benchmark.py --size-mib 1024 --edited
python3 scripts/benchmark.py --files 3000 --dir /some/directory/on/disk
```

Add `--download` for the other direction, and for the WAN, as root,
`--delay-ms 20 --loss 0.001 --mbit 200`, with `--cc bbr` to give all tools BBR.

## Why there is no QUIC

A QUIC transport was tried and removed. All its streams share one congestion window, so with CUBIC
the 64 MiB transfer above ran at 2 MiB/s. With the QUIC library's experimental BBR it matched TCP
with BBR, and beat TCP with CUBIC. But 256 MiB uploads over the same link lost their connection in 5
of 5 runs (cause not investigated), it was almost three times slower on loopback, and it used
several times the CPU.
