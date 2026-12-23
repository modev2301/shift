//! Containment of peer-supplied paths.

use crate::error::TransferError;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

/// Suffix of in-progress files. Peers may not name such files directly.
pub const PART_SUFFIX: &str = ".shift.part";
pub const MAX_PATH_LEN: usize = 4096;

fn denied(why: &str) -> TransferError {
    TransferError::PathDenied(why.to_string())
}

/// Resolve `rel` beneath `root`, or fail.
///
/// Rejects empty and absolute paths, `..`, NUL bytes, and any existing component that is a symlink
/// leading outside `root` (or dangling, since its target cannot be checked). The target itself need
/// not exist. The result is rooted at the canonical `root`.
///
/// This defends against malicious *peers*. A local user who can already write inside `root` could
/// swap in a symlink between this check and the open.
pub fn resolve_under_root(root: &Path, rel: &str) -> Result<PathBuf, TransferError> {
    resolve_under_canonical(&root.canonicalize()?, rel)
}

/// Same, for a root that is canonical already.
pub(crate) fn resolve_under_canonical(root: &Path, rel: &str) -> Result<PathBuf, TransferError> {
    if rel.is_empty() {
        return Err(denied("empty path"));
    }
    if rel.len() > MAX_PATH_LEN {
        return Err(denied("path too long"));
    }
    if rel.contains('\0') {
        return Err(denied("NUL byte in path"));
    }
    let mut out = root.to_path_buf();
    for comp in Path::new(rel).components() {
        let name = match comp {
            Component::Normal(n) => n,
            Component::CurDir => continue,
            Component::ParentDir => return Err(denied("'..' is not allowed")),
            Component::RootDir | Component::Prefix(_) => return Err(denied("absolute paths are not allowed")),
        };
        if cfg!(windows) && !is_safe_windows_name(&name.to_string_lossy()) {
            return Err(denied("invalid file name"));
        }
        out.push(name);
        match std::fs::symlink_metadata(&out) {
            Ok(m) if m.file_type().is_symlink() => {
                let target = out.canonicalize().map_err(|_| denied("dangling symlink"))?;
                if !target.starts_with(root) {
                    return Err(denied("symlink leaves the served directory"));
                }
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            // e.g. a parent component is a regular file
            Err(e) if e.kind() == ErrorKind::NotADirectory => return Err(denied("parent is not a directory")),
            Err(e) => return Err(e.into()),
        }
    }
    if out == root {
        return Err(denied("path names no file"));
    }
    if out.to_string_lossy().ends_with(PART_SUFFIX) {
        return Err(denied("reserved file name"));
    }
    Ok(out)
}

/// Reject alternate data streams (`a:b`), device names, and names Windows silently rewrites.
fn is_safe_windows_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or("").trim_end().to_ascii_uppercase();
    let numbered = (stem.starts_with("COM") || stem.starts_with("LPT")) && stem.chars().count() == 4;
    !name.contains(':')
        && !name.ends_with(['.', ' '])
        && !numbered
        && !matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
}

/// Path of the partial file for `dest`, in the same directory so the final rename is atomic.
pub fn part_path(dest: &Path) -> PathBuf {
    append_suffix(dest, PART_SUFFIX)
}

pub fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn accepts_paths_inside_root() {
        let d = tempdir().unwrap();
        let root = d.path().canonicalize().unwrap();
        assert_eq!(resolve_under_root(d.path(), "a/b.txt").unwrap(), root.join("a").join("b.txt"));
        assert_eq!(resolve_under_root(d.path(), "./a..b").unwrap(), root.join("a..b"));
    }

    #[test]
    fn rejects_escapes() {
        let d = tempdir().unwrap();
        for bad in ["", ".", "../x", "a/../../x", "a/..", "/etc/passwd", "a\0b", "x.shift.part"] {
            assert!(resolve_under_root(d.path(), bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_must_stay_inside() {
        use std::os::unix::fs::symlink;
        let d = tempdir().unwrap();
        let outside = tempdir().unwrap();
        std::fs::create_dir(d.path().join("real")).unwrap();
        symlink(d.path().join("real"), d.path().join("ok")).unwrap();
        symlink(outside.path(), d.path().join("evil")).unwrap();
        symlink(outside.path().join("nope"), d.path().join("dangling")).unwrap();
        assert!(resolve_under_root(d.path(), "ok/f").is_ok());
        assert!(resolve_under_root(d.path(), "evil/f").is_err());
        assert!(resolve_under_root(d.path(), "evil").is_err());
        assert!(resolve_under_root(d.path(), "dangling").is_err());
    }

    #[test]
    fn windows_names() {
        for bad in ["a:b", "NUL", "con.txt", "COM1", "x.", "x "] {
            assert!(!is_safe_windows_name(bad), "{bad:?}");
        }
        for ok in ["console", "a.txt", "common"] {
            assert!(is_safe_windows_name(ok), "{ok:?}");
        }
    }
}
