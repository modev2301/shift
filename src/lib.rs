//! Shift: parallel, resumable, authenticated file transfer over TCP and TLS.
//!
//! ```no_run
//! use shift::{Client, ConnectOptions, PushOptions, Server, ServerOptions, TransferOptions};
//!
//! # async fn example() -> Result<(), shift::TransferError> {
//! let server = Server::bind(ServerOptions::new("./downloads", "a long random secret", "./state"))?;
//! let port = server.local_addr()?.port();
//! tokio::spawn(server.run());
//!
//! let connect = ConnectOptions { token: Some("a long random secret".into()), ..Default::default() };
//! let mut client = Client::connect("localhost", port, &connect, TransferOptions::default()).await?;
//! let report = client.push("data.bin".as_ref(), "backup/data.bin", PushOptions::default()).await?;
//! println!("{} bytes at {:.0} MiB/s", report.bytes, report.throughput_mib_s);
//! client.close();
//! # Ok(())
//! # }
//! ```

pub mod auth;
pub mod base;
pub mod batch;
pub mod client;
pub mod compression;
pub mod config;
pub mod credentials;
pub mod error;
pub mod file_io;
pub mod integrity;
pub mod paths;
pub mod progress;
pub mod remote;
pub mod resume;
pub mod server;
pub mod tls;
pub mod transfer;
pub mod transport;
pub mod utils;

pub use base::{FileRange, TransferReport, TransferStatus};
pub use client::{Client, ListEntry, Listing, ManifestEntry, PullOptions, QuickCheck, TransferOptions};
pub use config::{Access, Config};
pub use error::TransferError;
pub use server::{Server, ServerOptions};
pub use tls::ServerTrust;
pub use transfer::push::PushOptions;
pub use transport::ConnectOptions;
