//! Positional file I/O. Offsets are explicit, so threads can share one handle safely.

use std::fs::File;
use std::io;

#[cfg(unix)]
pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

/// Loops over short writes and retries `EINTR` (std's implementation).
#[cfg(unix)]
pub fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, buf, offset)
}

// `seek_read`/`seek_write` move the handle's cursor but take their own offset, so concurrent use
// is fine as long as nobody relies on the cursor. Nothing here does.
#[cfg(windows)]
pub fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
pub fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_write(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                buf = &buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Copy between files, inside the kernel if possible. File systems with copy-on-write then only
/// reference the data.
pub fn copy_at(from: &File, mut src: u64, to: &File, mut dst: u64, mut len: u64) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        while len > 0 {
            let (mut s, mut d) = (src as i64, dst as i64);
            let n = len.min(1 << 30) as usize;
            // SAFETY: both descriptors are open, and the offsets are valid for writes.
            let n = unsafe { libc::copy_file_range(from.as_raw_fd(), &mut s, to.as_raw_fd(), &mut d, n, 0) };
            match n {
                1.. => (src, dst, len) = (src + n as u64, dst + n as u64, len - n as u64),
                // End of file, or not supported here. The fallback finds out.
                0 => break,
                _ if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted => {}
                _ => break,
            }
        }
    }
    let mut buf = vec![0; len.min(1024 * 1024) as usize];
    while len > 0 {
        let n = len.min(buf.len() as u64) as usize;
        read_exact_at(from, &mut buf[..n], src)?;
        write_all_at(to, &buf[..n], dst)?;
        (src, dst, len) = (src + n as u64, dst + n as u64, len - n as u64);
    }
    Ok(())
}

/// Ask the system to start writing this part of a file to disk, so that a later sync has less left
/// to do. Only a hint.
pub fn start_writeback(file: &File, offset: u64, len: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor is open; no memory is involved.
        unsafe { libc::sync_file_range(file.as_raw_fd(), offset as i64, len as i64, libc::SYNC_FILE_RANGE_WRITE) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, offset, len);
}

/// Open (or create) a partial file read-write *without truncating*, sized to `size`.
/// Returns the file and whether it already existed.
pub fn open_part(path: &std::path::Path, size: u64) -> io::Result<(File, bool)> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Private until complete; `apply_metadata` sets the final permissions.
        opts.custom_flags(libc::O_NOFOLLOW).mode(0o600);
    }
    let existed = path.exists();
    let file = opts.open(path)?;
    file.set_len(size)?;
    Ok((file, existed))
}

/// Permission bits to send along with a file. 0 where the platform has none.
pub fn mode_of(meta: &std::fs::Metadata) -> u16 {
    #[cfg(unix)]
    return std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) as u16 & 0o777;
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

/// Give a received file its modification time (0 = unknown) and permissions (0 = unknown).
///
/// The values come from the peer. Only ordinary permissions are honoured, never write access for
/// group or others. Failure is harmless, so it is only logged.
pub fn apply_metadata(file: &File, mtime_ns: i64, mode: u16) {
    if let Some(t) = u64::try_from(mtime_ns)
        .ok()
        .filter(|&n| n > 0)
        .and_then(|n| std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_nanos(n)))
    {
        if let Err(e) = file.set_modified(t) {
            tracing::debug!("cannot set modification time: {e}");
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if mode == 0 { 0o644 } else { mode & 0o755 | 0o400 };
        if let Err(e) = file.set_permissions(std::fs::Permissions::from_mode(mode.into())) {
            tracing::debug!("cannot set permissions: {e}");
        }
    }
    #[cfg(not(unix))]
    let _ = mode;
}

/// Run blocking file work off the async threads.
pub async fn blocking<T, F>(f: F) -> Result<T, crate::TransferError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, crate::TransferError> + Send + 'static,
{
    tokio::task::spawn_blocking(f).await.map_err(|e| crate::TransferError::Io(io::Error::other(e)))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_io_and_no_truncate() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("f");
        let (f, existed) = open_part(&p, 10).unwrap();
        assert!(!existed);
        write_all_at(&f, b"abc", 4).unwrap();
        drop(f);
        let (f, existed) = open_part(&p, 10).unwrap();
        assert!(existed);
        let mut b = [0; 3];
        read_exact_at(&f, &mut b, 4).unwrap();
        assert_eq!(&b, b"abc");
        assert!(read_exact_at(&f, &mut b, 9).is_err());
    }
}
