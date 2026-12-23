//! Tokens saved by `shift login`, one per server.

use crate::error::TransferError;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// `host:port` to token, in a file only its owner can read.
pub struct Credentials {
    path: PathBuf,
    tokens: BTreeMap<String, String>,
}

fn key(host: &str, port: u16) -> String {
    format!("{}:{port}", host.to_ascii_lowercase())
}

impl Credentials {
    pub fn load(state_dir: &Path) -> Result<Self, TransferError> {
        let path = state_dir.join("credentials.toml");
        let tokens = match std::fs::read_to_string(&path) {
            Ok(text) => toml::from_str(&text)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self { path, tokens })
    }

    pub fn get(&self, host: &str, port: u16) -> Option<&str> {
        self.tokens.get(&key(host, port)).map(String::as_str)
    }

    pub fn set(&mut self, host: &str, port: u16, token: &str) -> Result<(), TransferError> {
        self.tokens.insert(key(host, port), token.into());
        self.save()
    }

    /// Returns whether there was anything to remove.
    pub fn remove(&mut self, host: &str, port: u16) -> Result<bool, TransferError> {
        let found = self.tokens.remove(&key(host, port)).is_some();
        if found {
            self.save()?;
        }
        Ok(found)
    }

    fn save(&self) -> Result<(), TransferError> {
        if let Some(dir) = self.path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        // Written aside and renamed, so that a crash cannot lose the other tokens.
        let new = self.path.with_extension(format!("{}.tmp", std::process::id()));
        let _ = std::fs::remove_file(&new);
        crate::utils::write_private(&new, toml::to_string(&self.tokens)?.as_bytes())?;
        Ok(std::fs::rename(&new, &self.path)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_tokens_per_server_privately() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("state");
        let mut c = Credentials::load(&dir).unwrap();
        c.set("Host", 1, "a").unwrap();
        c.set("host", 2, "b").unwrap();
        c.set("::1", 1, "c\"\n").unwrap();
        let mut c = Credentials::load(&dir).unwrap();
        assert_eq!((c.get("host", 1), c.get("HOST", 2), c.get("::1", 1)), (Some("a"), Some("b"), Some("c\"\n")));
        assert_eq!(c.get("host", 3), None);
        assert!(c.remove("host", 1).unwrap() && !c.remove("host", 1).unwrap());
        assert_eq!(Credentials::load(&dir).unwrap().get("host", 1), None);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join("credentials.toml")).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
