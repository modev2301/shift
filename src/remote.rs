//! Command-line locations (`[user@]host[:port]:path`) and the mapping of local files to
//! destination paths.

use crate::client::ListEntry;
use crate::resume::SourceId;
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePath {
    /// Accepted for familiarity with scp, but meaningless: shift has no user accounts.
    pub user: Option<String>,
    pub host: String,
    pub port: Option<u16>,
    /// Relative to the server's directory, without leading slashes. Empty means its root.
    pub path: String,
}

impl RemotePath {
    /// Parse a location. `None` means that `s` is a local path.
    ///
    /// As with scp, anything with a colon before the first slash is remote; write `./a:b` for a
    /// local file with a colon in its name. IPv6 addresses need brackets: `[::1]:/file`.
    pub fn parse(s: &str) -> Option<Result<Self, String>> {
        let (user, rest) = match s.split_once('@') {
            Some((u, r)) if !u.contains(['/', ':', '\\']) => (Some(u.to_string()), r),
            _ => (None, s),
        };
        let (host, after) = if let Some(v6) = rest.strip_prefix('[') {
            let (host, after) = v6.split_once(']')?;
            (host, after.strip_prefix(':')?)
        } else {
            rest.split_once(':')?
        };
        if host.contains('/') || (cfg!(windows) && host.len() == 1) {
            return None;
        }
        if host.is_empty() {
            return Some(Err(format!("{s:?}: missing host name")));
        }
        // `host:123:/path` has a port; `host:123` is a file called 123.
        let (port, path) = match after.split_once(':') {
            Some((p, path)) if !p.contains('/') => match p.parse::<u16>() {
                Ok(port) if port != 0 => (Some(port), path),
                _ => return Some(Err(format!("{s:?}: invalid port {p:?}"))),
            },
            _ => (None, after),
        };
        let path = path.trim_start_matches('/').to_string();
        Some(Ok(Self { user, host: host.to_string(), port, path }))
    }

    /// Whether the path can only mean a directory.
    pub fn is_dir_like(&self) -> bool {
        self.path.is_empty() || self.path.ends_with('/')
    }
}

/// A local file and where it goes on the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upload {
    pub local: PathBuf,
    pub remote: String,
    pub size: u64,
    pub mtime_ns: i64,
}

/// `/`-separated form of a relative path. `None` if it is not valid UTF-8.
pub(crate) fn to_remote(path: &Path) -> Option<String> {
    let parts: Option<Vec<&str>> = path
        .components()
        .filter_map(|c| match c {
            Component::Normal(n) => Some(n.to_str()),
            _ => None,
        })
        .collect();
    parts.map(|p| p.join("/"))
}

fn to_remote_or_err(path: &Path) -> Result<String, String> {
    to_remote(path).ok_or_else(|| format!("{}: name is not valid UTF-8", path.display()))
}

/// Expand sources to the files to send, largest first.
///
/// Directory names are kept as with rsync: `-r dir` creates `dir/...`, `-r dir/` sends its
/// contents. A single file goes to exactly `dest`, unless that is directory-like.
pub fn plan_uploads(sources: &[String], dest: &RemotePath, recursive: bool) -> Result<Vec<Upload>, String> {
    let mut paths: Vec<(PathBuf, bool)> = Vec::new();
    for s in sources {
        // A literal name wins over its interpretation as a pattern.
        if s.contains(['*', '?', '[']) && !Path::new(s).exists() {
            let before = paths.len();
            for p in glob::glob(s).map_err(|e| format!("{s}: {e}"))? {
                paths.push((p.map_err(|e| e.to_string())?, false));
            }
            if paths.len() == before {
                return Err(format!("{s}: no match"));
            }
        } else {
            paths.push((PathBuf::from(s), s.ends_with('/') || s.ends_with(std::path::MAIN_SEPARATOR)));
        }
    }

    let single = paths.len() == 1;
    let dir = dest.path.trim_end_matches('/');
    let join = |rel: String| if dir.is_empty() { rel } else { format!("{dir}/{rel}") };
    let mut out = Vec::new();
    for (path, contents_only) in &paths {
        let meta = std::fs::metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
        if meta.is_file() {
            let remote = if single && !dest.is_dir_like() {
                dest.path.clone()
            } else {
                let name = path.file_name().ok_or_else(|| format!("{}: no file name", path.display()))?;
                join(to_remote_or_err(Path::new(name))?)
            };
            out.push(Upload { local: path.clone(), remote, size: meta.len(), mtime_ns: SourceId::of(&meta).mtime_ns });
            continue;
        }
        if !meta.is_dir() {
            return Err(format!("{}: not a regular file", path.display()));
        }
        if !recursive {
            return Err(format!("{}: is a directory (use -r)", path.display()));
        }
        let prefix = match path.file_name() {
            Some(name) if !contents_only => PathBuf::from(name),
            _ => PathBuf::new(),
        };
        for entry in walkdir::WalkDir::new(path) {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.file_type().is_symlink() {
                tracing::warn!("skipping symlink {}", entry.path().display());
            }
            if !entry.file_type().is_file() || crate::resume::is_working_file(entry.path()) {
                continue;
            }
            let rel = entry.path().strip_prefix(path).map_err(|e| e.to_string())?;
            let SourceId { size, mtime_ns } = SourceId::of(&entry.metadata().map_err(|e| e.to_string())?);
            let remote = join(to_remote_or_err(&prefix.join(rel))?);
            out.push(Upload { local: entry.path().into(), remote, size, mtime_ns });
        }
    }

    let mut seen: HashMap<&str, &Path> = HashMap::new();
    for u in &out {
        if let Some(other) = seen.insert(&u.remote, &u.local) {
            return Err(format!("{} and {} would both be sent to {:?}", other.display(), u.local.display(), u.remote));
        }
    }
    out.sort_by_key(|u| std::cmp::Reverse(u.size));
    Ok(out)
}

/// A file on the server and where it goes locally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Download {
    pub remote: String,
    pub local: PathBuf,
    /// `None` if not known yet.
    pub source: Option<SourceId>,
}

impl Download {
    /// `u64::MAX` if unknown.
    pub fn size(&self) -> u64 {
        self.source.map_or(u64::MAX, |s| s.size)
    }
}

/// Map the recursive listing of `source` to local files below the existing directory `dest`, with
/// the same rules as for uploads: `host:/dir` creates `dest/dir/...`, `host:/dir/` its contents.
///
/// The names come from the server, so each is confined to `dest`, following no symlink out of it.
pub fn plan_downloads(source: &RemotePath, listing: &[ListEntry], dest: &Path) -> Result<Vec<Download>, String> {
    let dir = source.path.trim_end_matches('/');
    let name = if source.is_dir_like() { "" } else { dir.rsplit('/').next().unwrap_or_default() };
    let join = |a: &str, b: &str| match (a, b) {
        ("", x) | (x, "") => x.to_string(),
        _ => format!("{a}/{b}"),
    };
    let dest = dest.canonicalize().map_err(|e| format!("{}: {e}", dest.display()))?;
    let mut out = Vec::new();
    for e in listing.iter().filter(|e| !e.is_dir) {
        let local = crate::paths::resolve_under_canonical(&dest, &join(name, &e.path))
            .map_err(|err| format!("{:?}: unsafe name in the server's listing: {err}", e.path))?;
        out.push(Download {
            remote: join(dir, &e.path),
            local,
            source: Some(SourceId { size: e.size, mtime_ns: e.mtime_ns }),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn remote(s: &str) -> RemotePath {
        RemotePath::parse(s).unwrap().unwrap()
    }

    #[test]
    fn parses_locations() {
        let r = remote("me@host:9000:/a/b");
        assert_eq!((r.user.as_deref(), &*r.host, r.port, &*r.path), (Some("me"), "host", Some(9000), "a/b"));
        let r = remote("host:/path");
        assert_eq!((&*r.host, r.port, &*r.path), ("host", None, "path"));
        let r = remote("[::1]:8080:/x");
        assert_eq!((&*r.host, r.port, &*r.path), ("::1", Some(8080), "x"));
        assert_eq!(remote("[::1]:/x").port, None);
        assert_eq!(remote("host:/a:b").path, "a:b");
        assert!(remote("host:/").is_dir_like() && remote("host:/a/").is_dir_like() && !remote("host:/a").is_dir_like());
        for local in ["file", "./a:b", "/a/b:c", "dir/x@y:z"] {
            assert_eq!(RemotePath::parse(local), None, "{local}");
        }
        for bad in ["host:99999:/x", "host:0:/x", ":/x"] {
            assert!(RemotePath::parse(bad).unwrap().is_err(), "{bad}");
        }
    }

    fn uploads(sources: &[String], dest: &str, recursive: bool) -> Vec<String> {
        plan_uploads(sources, &remote(dest), recursive).unwrap().into_iter().map(|u| u.remote).collect()
    }

    #[test]
    fn maps_files_and_directories() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("dir/sub")).unwrap();
        std::fs::write(d.path().join("dir/small"), b"1").unwrap();
        std::fs::write(d.path().join("dir/sub/big"), b"12345").unwrap();
        std::fs::write(d.path().join("dir/x.shift_checkpoint"), b"-").unwrap();
        let p = |s: &str| format!("{}/{s}", d.path().display());

        // Largest first, with paths relative to the source directory regardless of that order.
        assert_eq!(uploads(&[p("dir")], "h:/", true), ["dir/sub/big", "dir/small"]);
        assert_eq!(uploads(&[p("dir/")], "h:/to", true), ["to/sub/big", "to/small"]);
        assert_eq!(uploads(&[p("dir/small")], "h:/new", false), ["new"]);
        assert_eq!(uploads(&[p("dir/small")], "h:/new/", false), ["new/small"]);
        assert_eq!(uploads(&[p("dir/small"), p("dir/sub/big")], "h:/new", false), ["new/big", "new/small"]);
        assert_eq!(uploads(&[p("dir/sm*")], "h:/", false), ["small"]);
        let fails = |s: &[String]| plan_uploads(s, &remote("h:/"), false).is_err();
        assert!(fails(&[p("dir")]), "needs -r");
        assert!(fails(&[p("missing")]));
        assert!(fails(&[p("nomatch*")]));
        assert!(fails(&[p("dir/small"), p("dir/small")]), "same destination");
    }

    #[test]
    fn maps_downloads_and_confines_them() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().canonicalize().unwrap();
        let entry = |path: &str, is_dir| ListEntry { path: path.into(), is_dir, size: 1, mtime_ns: 0 };
        let plan = |src: &str, e: ListEntry| plan_downloads(&remote(src), &[e], d.path());
        let one = |src: &str, path: &str| {
            let p = plan(src, entry(path, false)).unwrap().remove(0);
            (p.remote, p.local.strip_prefix(&root).unwrap().to_str().unwrap().replace('\\', "/"))
        };
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(one("h:/a/dir", "x/y"), pair("a/dir/x/y", "dir/x/y"));
        assert_eq!(one("h:/a/dir/", "x/y"), pair("a/dir/x/y", "x/y"));
        assert_eq!(one("h:/", "x"), pair("x", "x"));
        assert_eq!(one("h:/a/file", ""), pair("a/file", "file"));
        assert!(plan("h:/", entry("d", true)).unwrap().is_empty());
        for bad in ["../x", "/etc/passwd", "a/../../x", "a\0b"] {
            assert!(plan("h:/", entry(bad, false)).is_err(), "{bad:?}");
        }
        assert!(plan("h:/..", entry("x", false)).is_err());
    }
}
