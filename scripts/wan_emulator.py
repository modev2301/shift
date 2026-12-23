#!/usr/bin/env python3
"""Emulate a WAN link between two network namespaces, for kernels without `tc netem`.

Creates one TUN device in each namespace and forwards packets between them with a fixed one-way
delay, random loss, and a rate limit with a tail-drop queue. Both ends use the real kernel
network stack. Needs root. Prints "ready" and runs until killed.

    wan_emulator.py NS_A IP_A NS_B IP_B --delay-ms 20 --loss 0.001 --mbit 200
"""

import argparse
import collections
import fcntl
import os
import random
import select
import struct
import subprocess
import time

TUNSETIFF, IFF_TUN, IFF_NO_PI = 0x400454CA, 0x0001, 0x1000


def open_tun(name, ns, ip, peer):
    fd = os.open("/dev/net/tun", os.O_RDWR | os.O_NONBLOCK)
    fcntl.ioctl(fd, TUNSETIFF, struct.pack("16sH22x", name.encode(), IFF_TUN | IFF_NO_PI))
    run = lambda *cmd: subprocess.run(cmd, check=True)
    run("ip", "link", "set", name, "netns", ns)
    run("ip", "-n", ns, "addr", "add", ip, "peer", peer, "dev", name)
    run("ip", "-n", ns, "link", "set", name, "up", "txqueuelen", "10000")
    return fd


def main():
    p = argparse.ArgumentParser()
    p.add_argument("ns_a"), p.add_argument("ip_a"), p.add_argument("ns_b"), p.add_argument("ip_b")
    p.add_argument("--delay-ms", type=float, default=20)
    p.add_argument("--loss", type=float, default=0.001)
    p.add_argument("--mbit", type=float, default=200)
    a = p.parse_args()
    tag = os.getpid() % 100000
    fds = [open_tun(f"wa{tag}", a.ns_a, a.ip_a, a.ip_b), open_tun(f"wb{tag}", a.ns_b, a.ip_b, a.ip_a)]
    peer = {fds[0]: fds[1], fds[1]: fds[0]}
    byte_time = 8 / (a.mbit * 1e6)
    max_queue = max(0.05, 2 * a.delay_ms / 1000)  # seconds of buffering: about one RTT
    line_free = dict.fromkeys(fds, 0.0)
    in_flight = {fd: collections.deque() for fd in fds}
    print("ready", flush=True)
    while True:
        now = time.monotonic()
        due = [q[0][0] for q in in_flight.values() if q]
        timeout = max(0.0, min(due) - now) if due else 1.0
        for fd in select.select(fds, [], [], timeout)[0]:
            for _ in range(64):
                try:
                    packet = os.read(fd, 65536)
                except BlockingIOError:
                    break
                now = time.monotonic()
                start = max(now, line_free[fd])
                if start - now > max_queue or random.random() < a.loss:
                    continue
                line_free[fd] = start + len(packet) * byte_time
                in_flight[fd].append((line_free[fd] + a.delay_ms / 1000, packet))
        now = time.monotonic()
        for fd, queue in in_flight.items():
            while queue and queue[0][0] <= now:
                try:
                    os.write(peer[fd], queue.popleft()[1])
                except OSError:
                    pass


if __name__ == "__main__":
    main()
