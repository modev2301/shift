# Roadmap

Not implemented, roughly in order of usefulness:

- **An independent security audit.**
- **Packages** for Homebrew, apt, winget and others.
- **Several tokens with different rights.** `server.access` applies to all clients alike.
- **Mirroring**: deleting what no longer exists at the source.
- **Symlinks and empty directories** are not copied.
- **Compression of small files.** With compression enabled, they are not batched.
- **Cleanup of abandoned partial files** on the server.

Tried and dropped: QUIC (see [BENCHMARKS.md](BENCHMARKS.md)), and forward error correction, which
cannot help inside a transport that already retransmits.
