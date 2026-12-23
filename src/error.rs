//! Error types for the Shift transfer system.
//!
//! This module defines the error types used throughout the transfer system.
//! Errors are designed to provide context about what went wrong and where.

use std::io;
use std::path::PathBuf;
use thiserror::Error;

/// Errors that can occur during file transfer operations.
///
/// This enum covers all error conditions that can arise during transfer,
/// from I/O operations to protocol violations. Each variant provides context
/// to help diagnose and recover from failures.
#[derive(Debug, Error)]
pub enum TransferError {
    /// An I/O error occurred during file or network operations.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// Failed to serialize or deserialize JSON data.
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Failed to serialize data to TOML format.
    #[error("TOML serialization error: {0}")]
    TomlSerialization(#[from] toml::ser::Error),

    /// Failed to deserialize data from TOML format.
    #[error("TOML deserialization error: {0}")]
    TomlDeserialization(#[from] toml::de::Error),

    /// An operation timed out before completion.
    #[error("Timeout error: {0}")]
    Timeout(#[from] tokio::time::error::Elapsed),

    /// A protocol-level error occurred (invalid message, version mismatch, etc.).
    #[error("Transfer protocol error: {0}")]
    ProtocolError(String),

    /// A configuration error (invalid settings, missing required fields, etc.).
    #[error("Configuration error: {0}")]
    ConfigError(String),

    /// The requested file was not found.
    #[error("File not found: {0}")]
    FileNotFound(PathBuf),

    /// The remote peer reported an error.
    #[error("Received error from remote: {0}")]
    RemoteError(String),

    /// A network-level error occurred (connection refused, reset, etc.).
    #[error("Network error: {0}")]
    NetworkError(String),

    /// A compression or decompression operation failed.
    #[error("Compression error: {0}")]
    CompressionError(String),

    /// A peer-supplied path was rejected.
    #[error("Path denied: {0}")]
    PathDenied(String),

    /// Authentication failed, in either direction.
    #[error("Authentication failed: {0}")]
    AuthFailed(String),

    /// TLS material could not be loaded or is invalid.
    #[error("TLS error: {0}")]
    Tls(String),

    /// End-to-end integrity check failed (e.g. BLAKE3 hash mismatch after transfer).
    #[error("Integrity check failed: {0}")]
    IntegrityCheckFailed(String),
}

impl TransferError {
    /// Whether opening a new stream and trying again could help.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::NetworkError(_) | Self::Timeout(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn test_io_error_conversion() {
        let io_error = io::Error::new(io::ErrorKind::NotFound, "File not found");
        let transfer_error: TransferError = io_error.into();

        match transfer_error {
            TransferError::Io(_) => {}
            _ => panic!("Expected Io error variant"),
        }
    }

    #[test]
    fn test_serialization_error_conversion() {
        let json_error = serde_json::from_str::<i32>("invalid json").unwrap_err();
        let transfer_error: TransferError = json_error.into();

        match transfer_error {
            TransferError::Serialization(_) => {}
            _ => panic!("Expected Serialization error variant"),
        }
    }

    #[test]
    fn test_toml_serialization_error_conversion() {
        // Create a TOML serialization error by trying to serialize a non-serializable type
        use std::sync::Mutex;

        // Create a non-serializable type (Mutex doesn't implement Serialize)
        let non_serializable = Mutex::new(42);
        let toml_error = toml::to_string(&non_serializable).unwrap_err();
        let transfer_error: TransferError = toml_error.into();

        match transfer_error {
            TransferError::TomlSerialization(_) => {}
            _ => panic!("Expected TomlSerialization error variant"),
        }
    }

    #[test]
    fn test_toml_deserialization_error_conversion() {
        let toml_error = toml::from_str::<i32>("invalid toml").unwrap_err();
        let transfer_error: TransferError = toml_error.into();

        match transfer_error {
            TransferError::TomlDeserialization(_) => {}
            _ => panic!("Expected TomlDeserialization error variant"),
        }
    }

    #[test]
    fn test_timeout_error_conversion() {
        // Produce a real `Elapsed` by timing out an always-pending future, then
        // verify it converts into the `Timeout` variant via `From`.
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        let elapsed = rt.block_on(async {
            tokio::time::timeout(std::time::Duration::from_millis(1), std::future::pending::<()>()).await.unwrap_err()
        });
        let transfer_error: TransferError = elapsed.into();

        match transfer_error {
            TransferError::Timeout(_) => {}
            _ => panic!("Expected Timeout error variant"),
        }
    }

    #[test]
    fn test_protocol_error() {
        let error = TransferError::ProtocolError("Invalid message format".to_string());
        let error_string = error.to_string();
        assert!(error_string.contains("Invalid message format"));
    }

    #[test]
    fn test_config_error() {
        let error = TransferError::ConfigError("Missing required field".to_string());
        let error_string = error.to_string();
        assert!(error_string.contains("Missing required field"));
    }

    #[test]
    fn test_file_not_found_error() {
        let path = PathBuf::from("/nonexistent/file.txt");
        let error = TransferError::FileNotFound(path.clone());
        let error_string = error.to_string();
        assert!(error_string.contains(path.to_string_lossy().as_ref()));
    }

    #[test]
    fn test_remote_error() {
        let error = TransferError::RemoteError("Connection lost".to_string());
        let error_string = error.to_string();
        assert!(error_string.contains("Connection lost"));
    }

    #[test]
    fn test_network_error() {
        let error = TransferError::NetworkError("Connection timeout".to_string());
        let error_string = error.to_string();
        assert!(error_string.contains("Connection timeout"));
    }

    #[test]
    fn test_compression_error() {
        let error = TransferError::CompressionError("Invalid compression format".to_string());
        let error_string = error.to_string();
        assert!(error_string.contains("Invalid compression format"));
    }

    #[test]
    fn test_integrity_check_failed() {
        let error = TransferError::IntegrityCheckFailed("BLAKE3 mismatch".to_string());
        let error_string = error.to_string();
        assert!(error_string.contains("Integrity check failed"));
        assert!(error_string.contains("BLAKE3 mismatch"));
    }

    #[test]
    fn test_error_debug_format() {
        let error = TransferError::ProtocolError("Test error".to_string());
        let debug_string = format!("{:?}", error);
        assert!(debug_string.contains("ProtocolError"));
        assert!(debug_string.contains("Test error"));
    }
}
