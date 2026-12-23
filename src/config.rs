//! `config.toml`.
//!
//! Every field here is honoured. Unknown keys are reported rather than silently ignored, so a
//! misspelled security setting does not go unnoticed.

use crate::error::TransferError;
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const DEFAULT_PORT: u16 = 8080;
/// Data streams a single transfer may use.
pub const MAX_STREAMS: usize = 256;
pub const TOKEN_ENV: &str = "SHIFT_AUTH_TOKEN";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub client: ClientConfig,
    pub security: SecurityConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// IP address to listen on. `::` accepts IPv4 as well.
    pub address: String,
    pub port: u16,
    /// Pushed files land here, and only files below here can be pulled.
    pub output_directory: String,
    pub access: Access,
    /// Concurrent client sessions, over all addresses.
    pub max_clients: usize,
    /// Allow compression of files served to pulling clients.
    pub enable_compression: bool,
    /// Largest file accepted, in bytes.
    pub max_file_size: Option<u64>,
    /// File extensions accepted for push, e.g. `["bin", "tar"]`. Unset, or containing `"*"`: all.
    pub allowed_extensions: Option<Vec<String>>,
    pub buffer_size: Option<usize>,
    pub socket_send_buffer_size: Option<usize>,
    pub socket_recv_buffer_size: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientConfig {
    pub enable_compression: bool,
    /// Same as `--streams`.
    pub parallel_streams: Option<usize>,
    /// Bytes per data frame (64 KiB to 8 MiB).
    pub buffer_size: Option<usize>,
    /// Leave socket buffers unset to keep kernel autotuning, which is usually faster.
    pub socket_send_buffer_size: Option<usize>,
    pub socket_recv_buffer_size: Option<usize>,
}

/// What clients may do. In the file: "read-write", "read-only" or "write-only".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct Access {
    pub read: bool,
    pub write: bool,
}

impl Default for Access {
    fn default() -> Self {
        Self { read: true, write: true }
    }
}

impl From<Access> for String {
    fn from(a: Access) -> Self {
        match (a.read, a.write) {
            (true, false) => "read-only",
            (false, true) => "write-only",
            _ => "read-write",
        }
        .into()
    }
}

impl TryFrom<String> for Access {
    type Error = String;
    fn try_from(s: String) -> Result<Self, String> {
        match s.as_str() {
            "read-write" => Ok(Self { read: true, write: true }),
            "read-only" => Ok(Self { read: true, write: false }),
            "write-only" => Ok(Self { read: false, write: true }),
            _ => Err(format!("access must be read-write, read-only or write-only, not {s:?}")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    /// Shared secret. `SHIFT_AUTH_TOKEN` in the environment takes precedence.
    pub auth_token: String,
    /// Serve clients that use `--plaintext`.
    pub allow_plaintext: bool,
    /// Concurrent sessions per client address. A transfer's data streams are not counted.
    pub max_connections_per_ip: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: "::".into(),
            port: DEFAULT_PORT,
            output_directory: "./downloads".into(),
            access: Access::default(),
            max_clients: 100,
            enable_compression: false,
            max_file_size: None,
            allowed_extensions: None,
            buffer_size: None,
            socket_send_buffer_size: None,
            socket_recv_buffer_size: None,
        }
    }
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self { auth_token: String::new(), allow_plaintext: false, max_connections_per_ip: 10 }
    }
}

impl Config {
    /// Load `path`, or return defaults if it does not exist.
    pub fn load(path: &Path) -> Result<Self, TransferError> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::parse(&text),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Like [`load`](Self::load), but a missing file is created with a fresh random token.
    /// Returns whether it was created.
    pub fn load_or_create(path: &Path) -> Result<(Self, bool), TransferError> {
        if path.exists() {
            return Ok((Self::load(path)?, false));
        }
        let mut config = Self::default();
        config.security.auth_token = crate::auth::generate_token()?;
        crate::utils::write_private(path, toml::to_string_pretty(&config)?.as_bytes())?;
        Ok((config, true))
    }

    pub fn parse(text: &str) -> Result<Self, TransferError> {
        for key in unknown_keys(&toml::from_str(text)?) {
            tracing::warn!("config: ignoring unknown setting `{key}`");
        }
        Ok(toml::from_str(text)?)
    }

    /// Token from the environment, else from the file.
    pub fn auth_token(&self) -> String {
        Self::env_token().unwrap_or_else(|| self.security.auth_token.clone())
    }

    pub fn env_token() -> Option<String> {
        std::env::var(TOKEN_ENV).ok().filter(|t| !t.is_empty())
    }
}

fn unknown_keys(table: &toml::Table) -> Vec<String> {
    const SOCKET: [&str; 3] = ["buffer_size", "socket_send_buffer_size", "socket_recv_buffer_size"];
    let known = |section: &str| -> Option<&[&str]> {
        Some(match section {
            "server" => &[
                "address",
                "port",
                "output_directory",
                "access",
                "max_clients",
                "enable_compression",
                "max_file_size",
                "allowed_extensions",
            ],
            "client" => &["enable_compression", "parallel_streams"],
            "security" => &["auth_token", "allow_plaintext", "max_connections_per_ip"],
            _ => return None,
        })
    };
    let mut out = Vec::new();
    for (section, value) in table {
        match (known(section), value.as_table()) {
            (Some(keys), Some(t)) => out.extend(
                t.keys()
                    .filter(|k| !keys.contains(&k.as_str()) && (section == "security" || !SOCKET.contains(&k.as_str())))
                    .map(|k| format!("{section}.{k}")),
            ),
            _ => out.push(section.clone()),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_config_is_valid_and_has_no_unknown_keys() {
        let text = include_str!("../config.toml");
        assert!(unknown_keys(&toml::from_str(text).unwrap()).is_empty());
        Config::parse(text).unwrap();
    }

    #[test]
    fn every_field_is_a_known_key() {
        let mut c = Config::default();
        c.server.max_file_size = Some(1);
        c.server.allowed_extensions = Some(vec!["a".into()]);
        c.server.buffer_size = Some(1);
        c.server.socket_send_buffer_size = Some(1);
        c.server.socket_recv_buffer_size = Some(1);
        c.client = ClientConfig {
            enable_compression: true,
            parallel_streams: Some(1),
            buffer_size: Some(1),
            socket_send_buffer_size: Some(1),
            socket_recv_buffer_size: Some(1),
        };
        let table = toml::from_str(&toml::to_string(&c).unwrap()).unwrap();
        assert!(unknown_keys(&table).is_empty());
    }

    #[test]
    fn reports_unknown_keys() {
        let t = toml::from_str("[performance]\nsimd_enabled=true\n[security]\nauth_tokn='x'\n").unwrap();
        assert_eq!(unknown_keys(&t), ["performance", "security.auth_tokn"]);
    }

    #[test]
    fn creates_private_file_with_random_token() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("config.toml");
        let (a, created) = Config::load_or_create(&p).unwrap();
        assert!(created && a.security.auth_token.len() >= 32);
        let (b, created) = Config::load_or_create(&p).unwrap();
        assert!(!created);
        assert_eq!(a.security.auth_token, b.security.auth_token);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        }
    }
}
