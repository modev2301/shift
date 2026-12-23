use clap::{Args, Parser, Subcommand};
use shift::remote::{plan_uploads, RemotePath, Upload};
use shift::transport::SocketBuffers;
use shift::utils::{format_bytes, to_hex};
use shift::{
    Client, Config, ConnectOptions, ManifestEntry, PushOptions, Server, ServerOptions, ServerTrust, TransferOptions,
    TransferReport, TransferStatus,
};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Parallel, resumable, authenticated file transfer.
///
/// Upload:    shift [OPTIONS] SOURCE... HOST[:PORT]:/PATH
/// Download:  shift [OPTIONS] HOST[:PORT]:/PATH DEST
#[derive(Parser)]
#[command(name = "shift", version, verbatim_doc_comment, subcommand_negates_reqs = true)]
struct Cli {
    /// Send directories recursively. As with rsync, `dir/` sends the contents of dir
    #[arg(short, long)]
    recursive: bool,

    /// Skip files the server already has. This is the default; see --force
    #[arg(short = 'u', long)]
    update: bool,

    /// Send files even if the server already has them
    #[arg(long, conflicts_with = "update")]
    force: bool,

    /// Never use QUIC
    #[arg(long)]
    tcp: bool,

    /// Number of parallel streams [default: automatic]
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u16).range(1..=256))]
    streams: Option<u16>,

    /// Print statistics for each file
    #[arg(long, conflicts_with = "json")]
    stats: bool,

    /// Print one JSON object per file to stdout
    #[arg(long)]
    json: bool,

    /// Configuration file
    #[arg(short, long, default_value = "config.toml", global = true)]
    config: PathBuf,

    #[command(flatten)]
    tls: TlsArgs,

    #[command(subcommand)]
    command: Option<Command>,

    #[arg(value_name = "PATH", num_args = 2.., required = true)]
    paths: Vec<String>,
}

#[derive(Args)]
struct TlsArgs {
    /// Require mutual TLS, using the certificates in --tls-dir
    #[arg(long, global = true)]
    tls: bool,

    /// Directory written by `shift tls-keygen`. Implies --tls [default: $TLS_CERT_DIR or ./tls-certs]
    #[arg(long, value_name = "DIR", global = true)]
    tls_dir: Option<PathBuf>,

    /// Encrypt, and accept only the server certificate with this SHA-256 fingerprint
    #[arg(long, value_name = "FINGERPRINT", conflicts_with_all = ["tls", "tls_dir", "insecure"])]
    pin: Option<String>,

    /// Encrypt, but do not verify the server's certificate
    #[arg(long, conflicts_with_all = ["tls", "tls_dir"])]
    insecure: bool,
}

impl TlsArgs {
    fn dir(&self) -> Option<PathBuf> {
        (self.tls || self.tls_dir.is_some()).then(|| {
            self.tls_dir
                .clone()
                .or_else(|| std::env::var_os("TLS_CERT_DIR").map(PathBuf::from))
                .unwrap_or_else(|| "./tls-certs".into())
        })
    }

    fn trust(&self) -> Result<Option<ServerTrust>, Error> {
        if let Some(dir) = self.dir() {
            return Ok(Some(ServerTrust::MutualTls(dir)));
        }
        if let Some(pin) = &self.pin {
            return Ok(Some(ServerTrust::Pinned(shift::tls::parse_fingerprint(pin)?)));
        }
        if self.insecure {
            eprintln!("WARNING: --insecure: the server's certificate is NOT verified.");
            eprintln!("WARNING: use --pin or --tls outside of testing.");
            return Ok(Some(ServerTrust::Insecure));
        }
        Ok(None)
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run the server (TCP and QUIC on the same port)
    Server {
        /// Accept the public default token. For local development only
        #[arg(long)]
        allow_default_token: bool,
    },
    /// Generate a CA, a server and a client certificate for --tls
    TlsKeygen {
        #[arg(default_value = "./tls-certs")]
        dir: PathBuf,
        /// Host name or IP address clients use to reach the server; repeatable
        /// [default: localhost, 127.0.0.1, ::1]
        #[arg(long = "san", value_name = "NAME", value_delimiter = ',')]
        sans: Vec<String>,
        /// Replace existing certificates
        #[arg(long)]
        overwrite: bool,
    },
}

fn main() -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).with_target(false).init();

    let cli = Cli::parse();
    let result = match &cli.command {
        Some(Command::TlsKeygen { dir, sans, overwrite }) => keygen(dir, sans, *overwrite),
        Some(Command::Server { allow_default_token }) => run_server(&cli, *allow_default_token),
        None => run_transfer(&cli),
    };
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("Error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn keygen(dir: &Path, sans: &[String], overwrite: bool) -> Result<bool, Error> {
    shift::tls::keygen(dir, sans, overwrite)?;
    eprintln!("Certificates written to {}", dir.display());
    eprintln!("Clients need ca.pem, client.pem and client-key.pem. Keep server-key.pem on the server.");
    Ok(true)
}

fn state_dir() -> PathBuf {
    let home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" });
    PathBuf::from(home.unwrap_or_else(|| ".".into())).join(".shift")
}

fn run_server(cli: &Cli, allow_default_token: bool) -> Result<bool, Error> {
    let (config, created) = Config::load_or_create(&cli.config)?;
    if created {
        eprintln!("Created {} with a random auth token; clients need the same token.", cli.config.display());
    }
    let mut opts = ServerOptions::from_config(&config, state_dir())?;
    opts.allow_default_token = allow_default_token;
    opts.tls_dir = cli.tls.dir();
    let root = opts.root.clone();
    let mutual = opts.tls_dir.is_some();
    tokio::runtime::Runtime::new()?.block_on(async {
        let server = Server::bind(opts)?;
        let quic = if server.has_quic() { "TCP + QUIC" } else { "TCP" };
        eprintln!("Listening on {} ({quic}), serving {}", server.local_addr()?, root.display());
        match server.fingerprint() {
            Some(print) => {
                eprintln!("Certificate fingerprint, for clients using --pin:\n  {}", to_hex(&print));
                eprintln!("Clients without --pin connect in plaintext. Use --tls to require encryption.");
            }
            None if mutual => eprintln!("TLS: mutual auth enabled"),
            None => {}
        }
        server.run().await;
        Ok(true)
    })
}

fn run_transfer(cli: &Cli) -> Result<bool, Error> {
    let (dest, sources) = cli.paths.split_last().ok_or("a source and a destination are required")?;
    let remote_dest = RemotePath::parse(dest).transpose()?;
    let remote_source = sources.iter().find_map(|s| RemotePath::parse(s)).transpose()?;
    let config = Config::load(&cli.config)?;
    match (remote_source, remote_dest) {
        (Some(_), Some(_)) => Err("cannot copy between two servers".into()),
        (None, None) => Err("either the source or the destination must be remote (HOST:/PATH)".into()),
        (Some(_), None) if sources.len() > 1 => Err("only one file can be downloaded at a time".into()),
        (Some(source), None) => runtime()?.block_on(pull(cli, &config, source, dest)),
        (None, Some(dest)) => {
            let uploads = plan_uploads(sources, &dest, cli.recursive)?;
            runtime()?.block_on(push(cli, &config, dest, uploads))
        }
    }
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Runtime::new()
}

async fn connect(cli: &Cli, config: &Config, remote: &RemotePath) -> Result<Client, Error> {
    if let Some(user) = &remote.user {
        eprintln!("Note: ignoring user {user:?}; shift authenticates by token or certificate.");
    }
    let c = &config.client;
    let trust = cli.tls.trust()?;
    if trust.is_none() {
        eprintln!("Note: this connection is authenticated but not encrypted. Use --tls or --pin to encrypt.");
    }
    let connect = ConnectOptions {
        token: Some(config.auth_token()),
        trust,
        force_tcp: cli.tcp,
        socket_buffers: SocketBuffers { send: c.socket_send_buffer_size, recv: c.socket_recv_buffer_size },
    };
    let opts = TransferOptions {
        streams: cli.streams.map(usize::from).or(c.parallel_streams),
        chunk_size: c.buffer_size,
        compress: c.enable_compression,
        show_progress: !cli.json,
    };
    let port = remote.port.unwrap_or(shift::config::DEFAULT_PORT);
    Ok(Client::connect(&remote.host, port, &connect, opts).await?)
}

async fn pull(cli: &Cli, config: &Config, source: RemotePath, dest: &str) -> Result<bool, Error> {
    let name = source.path.rsplit('/').next().filter(|n| !n.is_empty()).ok_or("the remote path names no file")?;
    let dest_path = PathBuf::from(dest);
    let is_dir = dest.ends_with('/') || dest.ends_with(std::path::MAIN_SEPARATOR) || dest_path.is_dir();
    let local = if is_dir { dest_path.join(name) } else { dest_path };
    let mut client = connect(cli, config, &source).await?;
    let result = client.pull(&source.path, &local).await;
    client.close().await;
    Ok(report(cli, &source.path, result))
}

async fn push(cli: &Cli, config: &Config, dest: RemotePath, mut uploads: Vec<Upload>) -> Result<bool, Error> {
    if uploads.is_empty() {
        return Err("no files to transfer".into());
    }
    let mut client = connect(cli, config, &dest).await?;
    let check = !cli.force;
    let mut ok = true;
    let mut hashes = std::collections::HashMap::new();

    // For several files, ask about all of them at once instead of one round trip each.
    if check && uploads.len() > 1 {
        let mut entries = Vec::with_capacity(uploads.len());
        let mut readable = Vec::with_capacity(uploads.len());
        for u in uploads {
            let local = u.local.clone();
            match shift::file_io::blocking(move || shift::integrity::hash_file(&local)).await {
                Ok((size, hash)) => {
                    entries.push(ManifestEntry { path: u.remote.clone(), size, hash });
                    readable.push(u);
                }
                Err(e) => ok &= report(cli, &u.local.display().to_string(), Err(e)),
            }
        }
        let have = client.check_manifest(&entries).await?;
        uploads = Vec::new();
        for ((upload, entry), have) in readable.into_iter().zip(entries).zip(have) {
            if have {
                let _ = shift::resume::delete_checkpoint(&upload.local);
                let skipped = TransferReport {
                    file: upload.local.display().to_string(),
                    status: TransferStatus::Skipped,
                    file_size: entry.size,
                    transport: client.transport_name().await,
                    ..Default::default()
                };
                report(cli, "", Ok(skipped));
            } else {
                hashes.insert(upload.remote.clone(), entry.hash);
                uploads.push(upload);
            }
        }
    }

    for upload in &uploads {
        let known_hash = hashes.get(&upload.remote).copied();
        // The manifest has already established that these files are needed.
        let opts = PushOptions { skip_unchanged: check && known_hash.is_none(), known_hash };
        let result = client.push(&upload.local, &upload.remote, opts).await;
        ok &= report(cli, &upload.local.display().to_string(), result);
    }
    client.close().await;
    Ok(ok)
}

/// Print the outcome of one file. Returns whether it succeeded.
fn report(cli: &Cli, file: &str, result: Result<TransferReport, shift::TransferError>) -> bool {
    let r = result.unwrap_or_else(|e| TransferReport {
        file: file.to_string(),
        status: TransferStatus::Failed,
        error: Some(e.to_string()),
        ..Default::default()
    });
    if cli.json {
        println!("{}", serde_json::to_string(&r).expect("report serialises"));
    }
    match r.status {
        TransferStatus::Failed => eprintln!("{}: FAILED: {}", r.file, r.error.as_deref().unwrap_or_default()),
        _ if cli.json => {}
        TransferStatus::Skipped => eprintln!("{}: unchanged, skipped ({})", r.file, format_bytes(r.file_size)),
        TransferStatus::Completed if cli.stats => eprintln!(
            "{}: {} in {} ms, {:.1} MiB/s, {}, streams {}->{} ({} replaced), rtt {:.2} ms, ranges {} ({} resumed)",
            r.file,
            format_bytes(r.bytes),
            r.duration_ms,
            r.throughput_mib_s,
            r.transport,
            r.streams_initial,
            r.streams_peak,
            r.stream_failures,
            r.rtt_ms,
            r.ranges_total,
            r.ranges_resumed,
        ),
        TransferStatus::Completed => eprintln!("{}: done ({})", r.file, format_bytes(r.file_size)),
    }
    r.status != TransferStatus::Failed
}
