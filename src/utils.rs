//! Small helpers.

use std::path::Path;

pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{size:.2} {}", UNITS[unit])
    }
}

pub fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Create a file readable only by its owner (on Unix). Fails if it already exists.
pub fn write_private(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(path)?.write_all(contents)
}

/// False for formats that are already compressed.
pub fn is_file_compressible(path: &Path) -> bool {
    const COMPRESSED: [&str; 20] = [
        "zip", "gz", "tgz", "bz2", "xz", "zst", "lz4", "7z", "rar", "mp3", "mp4", "avi", "mkv", "webm", "jpg", "jpeg",
        "png", "gif", "webp", "pdf",
    ];
    let ext = path.extension().map(|e| e.to_string_lossy().to_lowercase());
    !ext.is_some_and(|e| COMPRESSED.contains(&e.as_str()))
}

/// Round-trip time above which a link is treated as WAN and started with fewer streams.
const WAN_RTT_MS: f64 = 60.0;
const WAN_INITIAL_STREAMS: usize = 8;

/// Initial stream count for a file, before adaptive scaling.
pub fn initial_streams(file_size: u64, rtt_ms: f64) -> usize {
    const MIB: u64 = 1024 * 1024;
    let n = match file_size / MIB {
        0..=99 => 4,
        100..=1023 => 8,
        mib => ((mib / 150) as usize).clamp(8, 16),
    };
    if rtt_ms > WAN_RTT_MS {
        n.min(WAN_INITIAL_STREAMS)
    } else {
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes() {
        assert_eq!(format_bytes(3), "3 B");
        assert_eq!(format_bytes(1536), "1.50 KiB");
        assert_eq!(format_bytes(1 << 30), "1.00 GiB");
    }

    #[test]
    fn compressible() {
        assert!(is_file_compressible(Path::new("a.txt")));
        assert!(is_file_compressible(Path::new("a.tar")));
        assert!(is_file_compressible(Path::new("Makefile")));
        assert!(!is_file_compressible(Path::new("a.ZIP")));
    }

    #[test]
    fn streams() {
        assert_eq!(initial_streams(1, 0.1), 4);
        assert_eq!(initial_streams(100 << 30, 0.1), 16);
        assert_eq!(initial_streams(100 << 30, 100.0), 8);
    }
}
