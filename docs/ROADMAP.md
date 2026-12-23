# Roadmap

Not implemented, roughly in order of usefulness:

- **Recursive pull.** Only single files can be downloaded.
- **Metadata.** Permissions and modification times are not preserved.
- **Read-only and write-only access.** Every client that can authenticate can read and write
  everything below the server's directory.
- **Forward error correction.** Removed in 0.2: parity data inside a reliable, ordered stream cannot
  recover anything, since the transport already retransmits. It would only make sense together with
  a transport based on unreliable datagrams.
- **Cleanup of abandoned partial files** on the server.
