#!/usr/bin/env python3
"""Compare shift with scp, rsync, rclone and iperf3, on loopback or an emulated WAN.

    cargo build --release
    scripts/benchmark.py --size-mib 2048 --runs 3                       # loopback
    scripts/benchmark.py --files 2000 --file-kib 16                     # a directory of small files
    sudo scripts/benchmark.py --size-mib 100 --delay-ms 20 --loss 0.001 --mbit 200
    scripts/benchmark.py --size-mib 1024 --edited                       # update an older version

Files live in /dev/shm unless --dir says otherwise, so storage is not measured, and contain random data, so compression does
not help anyone. CPU is user+system seconds of client and server together. RSS is the peak of the
largest single process on either side. WAN mode needs root; it uses `tc netem`, or
scripts/wan_emulator.py where the kernel lacks it. Tools that are not installed are skipped.
"""

import argparse
import getpass
import os
import re
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
TICK = os.sysconf("SC_CLK_TCK")
NS = ("shiftbench-a", "shiftbench-b")
IPS = ("10.213.7.1", "10.213.7.2")


def sh(*cmd, **kw):
    return subprocess.run([str(c) for c in cmd], check=True, **kw)


def quiet(*cmd):
    return subprocess.run([str(c) for c in cmd], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def tree(pid):
    """pid and all its descendants."""
    out = [pid]
    try:
        for t in os.listdir(f"/proc/{pid}/task"):
            for child in Path(f"/proc/{pid}/task/{t}/children").read_text().split():
                out += tree(int(child))
    except OSError:
        pass
    return out


def cpu_seconds(pid):
    """CPU used by a process tree, including reaped children."""
    total = 0
    for p in tree(pid):
        try:
            f = Path(f"/proc/{p}/stat").read_text().rsplit(")", 1)[1].split()
            total += sum(map(int, f[11:15]))
        except OSError:
            pass
    return total / TICK


def peak_rss_mib(pid):
    peak = 0
    for p in tree(pid):
        try:
            m = re.search(r"VmHWM:\s+(\d+)", Path(f"/proc/{p}/status").read_text())
            peak = max(peak, int(m[1]) / 1024 if m else 0)
        except OSError:
            pass
    return peak


class Bench:
    def __init__(self, args, work):
        self.args, self.work, self.procs = args, work, []
        self.wan = args.delay_ms is not None
        self.host = IPS[1] if self.wan else "127.0.0.1"
        self.client_ns = ["ip", "netns", "exec", NS[0]] if self.wan else []
        self.server_ns = ["ip", "netns", "exec", NS[1]] if self.wan else []
        self.remote, self.local = work / "remote", work / "local"
        origin, self.dst = (self.remote, self.local) if args.download else (self.local, self.remote)
        self.name = "src" if args.files else "src.bin"
        # Copied to a directory, keeping its name.
        self.src, self.out = origin / self.name, self.dst / self.name
        self.old = work / "old.bin"
        self.total = args.files * args.file_kib * 1024 if args.files else args.size_mib << 20
        self.remote.mkdir()
        self.local.mkdir()

    def spawn(self, cmd, ns, **kw):
        kw.setdefault("stdout", subprocess.DEVNULL)
        kw.setdefault("stderr", subprocess.DEVNULL)
        p = subprocess.Popen([str(c) for c in [*ns, *cmd]], **kw)
        self.procs.append(p)
        return p

    def set_congestion_control(self):
        for ns, peer in zip(NS, IPS[::-1]):
            dev = re.search(r"dev (\S+)", sh("ip", "-n", ns, "route", "get", peer, capture_output=True, text=True).stdout)[1]
            sh("ip", "-n", ns, "route", "replace", f"{peer}/32", "dev", dev, "congctl", self.args.cc)

    def setup_link(self):
        a = self.args
        for ns in NS:
            sh("ip", "netns", "add", ns)
            sh("ip", "-n", ns, "link", "set", "lo", "up")
        sh("ip", "link", "add", "sbv0", "netns", NS[0], "type", "veth", "peer", "name", "sbv1", "netns", NS[1])
        netem = ["delay", f"{a.delay_ms}ms", "loss", f"{a.loss * 100}%", "rate", f"{a.mbit}mbit", "limit", "10000"]
        if all(quiet("tc", "-n", ns, "qdisc", "add", "dev", d, "root", "netem", *netem) for ns, d in zip(NS, ["sbv0", "sbv1"])):
            for ns, dev, ip in zip(NS, ["sbv0", "sbv1"], IPS):
                sh("ip", "-n", ns, "addr", "add", f"{ip}/24", "dev", dev)
                sh("ip", "-n", ns, "link", "set", dev, "up")
            return "tc netem"
        p = self.spawn(
            [HERE / "wan_emulator.py", NS[0], IPS[0], NS[1], IPS[1], "--delay-ms", a.delay_ms, "--loss", a.loss, "--mbit", a.mbit],
            [], stdout=subprocess.PIPE, stderr=None, text=True,
        )
        assert p.stdout.readline().strip() == "ready"
        return "scripts/wan_emulator.py"

    def start_sshd(self):
        w = self.work
        for key in ("host", "user"):
            sh("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", w / key)
        (w / "sshd.conf").write_text(
            f"Port 2222\nHostKey {w}/host\nAuthorizedKeysFile {w}/user.pub\nStrictModes no\n"
            f"UsePAM no\nPidFile none\nPermitRootLogin yes\nSubsystem sftp internal-sftp\n"
        )
        if os.geteuid() == 0:
            Path("/run/sshd").mkdir(exist_ok=True)
        return self.spawn([shutil.which("sshd") or "/usr/sbin/sshd", "-D", "-f", w / "sshd.conf"], self.server_ns)

    def start_shift(self):
        w = self.work
        binary = Path(self.args.shift).resolve()
        (w / "config.toml").write_text(f"[server]\nport = 2300\noutput_directory = '{self.remote}'\n[security]\nauth_token = 'benchmark-token-benchmark'\nallow_plaintext = true\n")
        self.env = {**os.environ, "HOME": str(w)}
        self.spawn([binary, "tls-keygen", w / "certs", "--san", self.host], []).wait()
        plain = self.spawn([binary, "server", "-c", w / "config.toml"], self.server_ns, env=self.env)
        (w / "tls.toml").write_text((w / "config.toml").read_text().replace("2300", "2301"))
        tls = self.spawn([binary, "server", "-c", w / "tls.toml", "--tls-dir", w / "certs"], self.server_ns, env=self.env)
        base = [binary, "-c", w / "config.toml", "--json", *(["-r"] if self.args.files else [])]

        def paths(port):
            if self.args.download:
                return [f"{self.host}:{port}:/{self.name}", f"{self.dst}/"]
            return [self.src, f"{self.host}:{port}:/"]

        secure = [*base, "--tls-dir", w / "certs"]
        return [
            ("shift (plaintext)", [*base, "--plaintext", *paths(2300)], plain),
            ("shift --tls", [*secure, *paths(2301)], tls),
        ]

    def tools(self):
        out = self.start_shift()
        user = getpass.getuser()
        a, r = self.args, ["-r"] if self.args.files else []
        ends = [self.src, f"{self.dst}/"]
        ends[0 if a.download else 1] = f"{user}@{self.host}:{ends[0 if a.download else 1]}"
        if shutil.which("scp") and (shutil.which("sshd") or Path("/usr/sbin/sshd").exists()):
            sshd = self.start_sshd()
            opts = f"-i {self.work}/user -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
            out.append(("scp", ["scp", *r, "-q", "-P", "2222", *opts.split(), *ends], sshd))
            if shutil.which("rsync"):
                out.append(("rsync (ssh)", ["rsync", "-t", *r, *(["--no-whole-file"] if a.edited else ["-W"]), "-e", f"ssh -p 2222 {opts}", *ends], sshd))
            if shutil.which("rclone"):
                sftp = f":sftp,host={self.host},port=2222,user={user},key_file={self.work}/user,shell_type=unix:"
                ends = [self.src, self.out]
                ends[0 if a.download else 1] = f"{sftp}{ends[0 if a.download else 1]}"
                out.append(("rclone (sftp)", ["rclone", "copy" if r else "copyto", "--config", "/dev/null", *ends], sshd))
        return out

    def received(self):
        files = self.out.iterdir() if self.args.files else [self.out]
        return sum(f.stat().st_size for f in files)

    def edit(self):
        self.src.rename(self.old)
        # In small pieces: children would inherit this process's peak memory use.
        with open(self.old, "rb") as old, open(self.src, "wb") as new:
            for i in range(self.args.size_mib):
                block = bytearray(old.read(1 << 20))
                if i % max(1, self.args.size_mib // 10) == 0:
                    block[12345] ^= 1
                if i == self.args.size_mib // 2:
                    new.write(os.urandom(100_000))
                new.write(block)
        self.total += 100_000

    def measure(self, cmd, server):
        for old in self.dst.iterdir():
            shutil.rmtree(old) if old.is_dir() else old.unlink()
        if self.args.edited:
            shutil.copy(self.old, self.out)
        if self.args.unchanged:
            sh("cp", "-pr", self.src, self.dst)
        if self.args.dir != "/dev/shm":
            os.sync()  # do not pay for the previous run's data
        before = cpu_seconds(server.pid)
        start = time.monotonic()
        p = subprocess.Popen([str(c) for c in [*self.client_ns, *cmd]], env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        err = p.stderr.read()
        _, status, usage = os.wait4(p.pid, 0)
        elapsed = time.monotonic() - start
        p.returncode = os.waitstatus_to_exitcode(status)
        if p.returncode or self.received() != self.total:
            raise RuntimeError(err.decode(errors="replace")[-500:])
        time.sleep(0.2)  # let ssh session processes exit and be accounted
        cpu = usage.ru_utime + usage.ru_stime + cpu_seconds(server.pid) - before
        return elapsed, cpu, max(usage.ru_maxrss / 1024, peak_rss_mib(server.pid))

    def iperf(self):
        self.spawn(["iperf3", "-s", "-p", "2400"], self.server_ns)
        time.sleep(0.5)
        for streams in (1, 8):
            cmd = [*self.client_ns, "iperf3", "-c", self.host, "-p", "2400", "-t", "4", "-P", str(streams), "-f", "M"]
            out = subprocess.run(cmd, capture_output=True, text=True).stdout
            rates = re.findall(r"([\d.]+) MBytes/sec.*receiver", out)
            print(f"| iperf3 -P {streams} (network only) | {rates[-1] if rates else 'failed'} | | | |", flush=True)

    def run(self):
        a = self.args
        if a.files:
            self.src.mkdir()
            for i in range(a.files):
                (self.src / f"{i:06}").write_bytes(os.urandom(a.file_kib * 1024))
            what = f"{a.files} files of {a.file_kib} KiB"
        else:
            with open(self.src, "wb") as f:
                for _ in range(a.size_mib):
                    f.write(os.urandom(1 << 20))
            what = f"{a.size_mib} MiB"
            if a.edited:
                self.edit()
                what += " with about 10 changed bytes and 100 kB inserted, replacing the older version"
        link = f"{a.delay_ms} ms one-way delay, {a.loss:.2%} loss, {a.mbit} Mbit/s ({self.setup_link()}), TCP {a.cc}" if self.wan else "loopback"
        what += " (unchanged)" if a.unchanged else ""
        print(f"{'download' if a.download else 'upload'}: {what} of random data, {link}, {os.cpu_count()} CPUs, median of {a.runs}\n")
        print("| Tool | MiB/s | seconds | CPU s | peak RSS MiB |\n|---|---:|---:|---:|---:|")
        if self.wan:
            self.set_congestion_control()
        tools = self.tools()
        time.sleep(1)
        for name, cmd, server in tools:
            if a.only and a.only not in name:
                continue
            try:
                runs = [self.measure(cmd, server) for _ in range(a.runs)]
            except RuntimeError as e:
                print(f"| {name} | failed: {str(e).strip().splitlines()[-1:]} | | | |", flush=True)
                continue
            t, cpu, rss = (statistics.median(x) for x in zip(*runs))
            print(f"| {name} | {self.total / t / (1 << 20):.1f} | {t:.2f} | {cpu:.2f} | {rss:.0f} |", flush=True)
        if shutil.which("iperf3") and not a.only:
            self.iperf()

    def cleanup(self):
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        for p in self.procs:
            p.wait()
        if self.wan:
            for ns in NS:
                quiet("ip", "netns", "del", ns)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--shift", default=HERE.parent / "target/release/shift", help="shift binary")
    p.add_argument("--size-mib", type=int, default=1024)
    p.add_argument("--files", type=int, default=0, help="copy a directory of this many files instead of one file")
    p.add_argument("--file-kib", type=int, default=16)
    p.add_argument("--edited", action="store_true", help="the destination has a slightly different version already")
    p.add_argument("--unchanged", action="store_true", help="the destination is up to date already")
    p.add_argument("--download", action="store_true", help="copy from the server instead of to it")
    p.add_argument("--dir", default="/dev/shm", help="where to put the files; a directory on disk includes the cost of storage")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--delay-ms", type=float, help="one-way delay; enables WAN mode")
    p.add_argument("--loss", type=float, default=0.001, help="fraction of packets lost, each way")
    p.add_argument("--mbit", type=float, default=200)
    p.add_argument("--cc", default="cubic", help="TCP congestion control in WAN mode (Linux default: cubic)")
    p.add_argument("--only", help="run only the tools whose name contains this")
    args = p.parse_args()
    with tempfile.TemporaryDirectory(dir=args.dir) as d:
        bench = Bench(args, Path(d))
        try:
            bench.run()
        finally:
            bench.cleanup()


if __name__ == "__main__":
    main()
