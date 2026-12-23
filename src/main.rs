use clap::{Args, Parser, Subcommand};
use shift::batch::{self, Item};
use shift::credentials::Credentials;
use shift::file_io::blocking;
use shift::integrity::{hash_file, Hash};
use shift::remote::{plan_downloads, plan_uploads, Download, RemotePath, Upload};
use shift::resume::SourceId;
use shift::transport::SocketBuffers;
use shift::utils::{format_bytes, to_hex};
use shift::{
    Client, Config, ConnectOptions, ManifestEntry, PullOptions, PushOptions, QuickCheck, Server, ServerOptions,
    ServerTrust, TransferOptions, TransferReport, TransferStatus,
};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[cfg(target_env = "musl")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Parallel, resumable, authenticated file transfer.
///
/// Upload:    shift [OPTIONS] SOURCE... HOST[:PORT]:/PATH
/// Download:  shift [OPTIONS] HOST[:PORT]:/PATH... DEST
#[derive(Parser)]
#[command(name = "shift", version, verbatim_doc_comment, subcommand_negates_reqs = true)]
struct Cli {
    /// Copy directories recursively. As with rsync, `dir/` means the contents of dir
    #[arg(short, long, global = true)]
    recursive: bool,

    /// Transfer files even if the other side already has identical ones
    #[arg(long)]
    force: bool,

    /// Compare the content of files even if size and modification time are the same
    #[arg(long, conflicts_with = "force")]
    checksum: bool,

    /// Send changed files in full instead of only the changed parts
    #[arg(short = 'W', long)]
    whole_file: bool,

    /// Number of parallel streams [default: automatic]
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u16).range(1..=256))]
    streams: Option<u16>,

    /// Print statistics for each file
    #[arg(long, conflicts_with = "json")]
    stats: bool,

    /// Print one JSON object per file to stdout
    #[arg(long, global = true)]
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
    /// Use mutual TLS instead of a token, with the certificates in --tls-dir
    #[arg(long, global = true)]
    tls: bool,

    /// Directory written by `shift tls-keygen`. Implies --tls [default: $TLS_CERT_DIR or ./tls-certs]
    #[arg(long, value_name = "DIR", global = true)]
    tls_dir: Option<PathBuf>,

    /// Accept only the server certificate with this SHA-256 fingerprint, in addition to the token
    #[arg(long, value_name = "FINGERPRINT", global = true, conflicts_with_all = ["tls", "tls_dir", "plaintext"])]
    pin: Option<String>,

    /// Do not encrypt. The server has to allow it
    #[arg(long, global = true, conflicts_with_all = ["tls", "tls_dir"])]
    plaintext: bool,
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
        if self.plaintext {
            eprintln!("WARNING: --plaintext: anyone on the network path can read and alter this transfer.");
            return Ok(None);
        }
        Ok(Some(ServerTrust::Token))
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run the server (TCP and TLS on the same port)
    Server {
        /// Accept the public default token. For local development only
        #[arg(long)]
        allow_default_token: bool,
    },
    /// Save the token of a server, so that later commands need nothing but its name
    Login {
        #[arg(value_name = "HOST[:PORT]")]
        server: String,
    },
    /// Forget the token of a server
    Logout {
        #[arg(value_name = "HOST[:PORT]")]
        server: String,
    },
    /// List files on a server
    Ls {
        #[arg(value_name = "HOST:/PATH")]
        location: String,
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
        Some(Command::Login { server }) => login(&cli, server),
        Some(Command::Logout { server }) => logout(server),
        Some(Command::Ls { location }) => run_list(&cli, location),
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
        eprintln!("Created {} with a random auth_token.", cli.config.display());
    }
    let mut opts = ServerOptions::from_config(&config, state_dir())?;
    opts.allow_default_token = allow_default_token;
    opts.tls_dir = cli.tls.dir();
    let root = opts.root.clone();
    let mutual = opts.tls_dir.is_some();
    tokio::runtime::Runtime::new()?.block_on(async {
        let server = Server::bind(opts)?;
        eprintln!("Listening on {}, serving {}", server.local_addr()?, root.display());
        match server.fingerprint() {
            Some(print) => {
                eprintln!(
                    "On each client, once:  shift login HOST  (with the auth_token from {})",
                    cli.config.display()
                );
                eprintln!("Certificate fingerprint, for --pin: {}", to_hex(&print));
                if config.security.allow_plaintext {
                    eprintln!("WARNING: allow_plaintext is on; clients may connect without encryption.");
                }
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
    let remote_sources = sources.iter().filter_map(|s| RemotePath::parse(s)).collect::<Result<Vec<_>, _>>()?;
    let config = Config::load(&cli.config)?;
    match (remote_sources.len(), remote_dest) {
        (1.., Some(_)) => Err("cannot copy between two servers".into()),
        (0, None) => Err("either the source or the destination must be remote (HOST:/PATH)".into()),
        (0, Some(dest)) => {
            let uploads = plan_uploads(sources, &dest, cli.recursive)?;
            runtime()?.block_on(push(cli, &config, dest, uploads))
        }
        (n, None) => {
            let first = &remote_sources[0];
            if n != sources.len() || remote_sources.iter().any(|r| (&r.host, r.port) != (&first.host, first.port)) {
                return Err("all sources must be on the same server".into());
            }
            runtime()?.block_on(pull(cli, &config, remote_sources, dest))
        }
    }
}

/// Interpret `HOST[:PORT]`.
fn parse_server(s: &str) -> Result<RemotePath, Error> {
    match RemotePath::parse(&format!("{s}:/")) {
        Some(Ok(r)) if r.path.is_empty() => Ok(r),
        Some(Err(e)) => Err(e.into()),
        _ => Err(format!("{s:?} is not of the form HOST[:PORT]").into()),
    }
}

fn login(cli: &Cli, server: &str) -> Result<bool, Error> {
    use std::io::IsTerminal;
    let server = parse_server(server)?;
    let port = server.port.unwrap_or(shift::config::DEFAULT_PORT);
    let token = if std::io::stdin().is_terminal() {
        rpassword::prompt_password(format!("Token for {} (auth_token in the server's config.toml): ", server.host))?
    } else {
        std::io::read_to_string(std::io::stdin())?
    };
    let token = token.trim();
    if token.is_empty() {
        return Err("no token given".into());
    }
    let connect = ConnectOptions { token: Some(token.into()), trust: cli.tls.trust()?, ..Default::default() };
    // Do not save what does not work.
    let client = runtime()?.block_on(Client::connect(&server.host, port, &connect, TransferOptions::default()))?;
    client.close();
    Credentials::load(&state_dir())?.set(&server.host, port, token)?;
    eprintln!("Logged in to {}. Try: shift ls {}:/", server.host, server.host);
    Ok(true)
}

fn logout(server: &str) -> Result<bool, Error> {
    let server = parse_server(server)?;
    let port = server.port.unwrap_or(shift::config::DEFAULT_PORT);
    if !Credentials::load(&state_dir())?.remove(&server.host, port)? {
        return Err(format!("not logged in to {}:{port}", server.host).into());
    }
    eprintln!("Forgot the token of {}:{port}", server.host);
    Ok(true)
}

fn run_list(cli: &Cli, location: &str) -> Result<bool, Error> {
    let config = Config::load(&cli.config)?;
    runtime()?.block_on(list(cli, &config, location))
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Runtime::new()
}

async fn connect(cli: &Cli, config: &Config, remote: &RemotePath) -> Result<Client, Error> {
    if let Some(user) = &remote.user {
        eprintln!("Note: ignoring user {user:?}; shift authenticates by token or certificate.");
    }
    let c = &config.client;
    let port = remote.port.unwrap_or(shift::config::DEFAULT_PORT);
    let token = match Config::env_token() {
        Some(t) => t,
        None => match Credentials::load(&state_dir())?.get(&remote.host, port) {
            Some(t) => t.to_string(),
            None => config.auth_token(),
        },
    };
    let connect = ConnectOptions {
        token: Some(token),
        trust: cli.tls.trust()?,
        socket_buffers: SocketBuffers { send: c.socket_send_buffer_size, recv: c.socket_recv_buffer_size },
    };
    let opts = TransferOptions {
        streams: cli.streams.map(usize::from).or(c.parallel_streams),
        chunk_size: c.buffer_size,
        compress: c.enable_compression,
        whole_files: cli.whole_file,
        show_progress: !cli.json,
    };
    Ok(Client::connect(&remote.host, port, &connect, opts).await?)
}

/// Outcome of a whole run.
#[derive(Default)]
struct Tally {
    many: bool,
    transferred: usize,
    unchanged: usize,
    failed: usize,
    bytes: u64,
}

impl Tally {
    fn total(&self) -> usize {
        self.transferred + self.unchanged + self.failed
    }

    /// Print the outcome of one file and count it.
    fn add(&mut self, cli: &Cli, file: &str, result: Result<TransferReport, shift::TransferError>) {
        let r = result.unwrap_or_else(|e| TransferReport {
            file: file.to_string(),
            status: TransferStatus::Failed,
            error: Some(e.to_string()),
            ..Default::default()
        });
        self.bytes += r.bytes;
        match r.status {
            TransferStatus::Completed => self.transferred += 1,
            TransferStatus::Skipped => self.unchanged += 1,
            TransferStatus::Failed => self.failed += 1,
        }
        // In a big directory, this would drown everything else.
        if r.status != TransferStatus::Skipped || cli.json || cli.stats || !self.many {
            report(cli, &r);
        }
    }

    /// Print a summary, and return whether everything succeeded.
    fn finish(self, cli: &Cli, start: Instant) -> bool {
        if !cli.json && self.total() > 1 {
            let secs = start.elapsed().as_secs_f64();
            eprintln!(
                "{} transferred ({} in {secs:.1} s, {:.1} MiB/s), {} unchanged, {} failed",
                self.transferred,
                format_bytes(self.bytes),
                self.bytes as f64 / (1024.0 * 1024.0) / secs.max(1e-9),
                self.unchanged,
                self.failed,
            );
        }
        self.failed == 0
    }
}

async fn list(cli: &Cli, config: &Config, location: &str) -> Result<bool, Error> {
    let remote = RemotePath::parse(location).ok_or("ls needs a remote path (HOST:/PATH)")??;
    let mut client = connect(cli, config, &remote).await?;
    let listing = client.list(&remote.path, cli.recursive).await?;
    client.close();
    for e in &listing.entries {
        if cli.json {
            println!("{}", serde_json::json!({ "path": e.path, "dir": e.is_dir, "size": e.size }));
        } else if e.is_dir {
            println!("{:>12}  {}/", "-", printable(&e.path));
        } else {
            let name = if e.path.is_empty() { &remote.path } else { &e.path };
            println!("{:>12}  {}", format_bytes(e.size), printable(name));
        }
    }
    warn_skipped(listing.skipped);
    Ok(true)
}

fn warn_skipped(n: u64) {
    if n > 0 {
        eprintln!("Note: {n} entries left out (symlinks, unreadable, or names that cannot be transferred).");
    }
}

/// Names may come from the other side, so keep control characters away from the terminal.
fn printable(s: &str) -> String {
    s.chars().map(|c| if c.is_control() { '?' } else { c }).collect()
}

async fn pull(cli: &Cli, config: &Config, sources: Vec<RemotePath>, dest: &str) -> Result<bool, Error> {
    let start = Instant::now();
    let dest_path = PathBuf::from(dest);
    let dest_is_dir = dest.ends_with('/') || dest.ends_with(std::path::MAIN_SEPARATOR) || dest_path.is_dir();
    if sources.len() > 1 && !dest_is_dir {
        return Err(format!("{dest}: not a directory; end it with '/' to create it").into());
    }
    let mut client = connect(cli, config, &sources[0]).await?;
    let mut plan = Vec::new();
    let mut skipped = 0;
    for source in &sources {
        let listing = if cli.recursive { Some(client.list(&source.path, true).await?) } else { None };
        match listing {
            // A path that turns out to be a file is handled like one without -r.
            Some(l) if !matches!(&l.entries[..], [e] if e.path.is_empty()) => {
                skipped += l.skipped;
                std::fs::create_dir_all(&dest_path)?;
                plan.extend(plan_downloads(source, &l.entries, &dest_path)?);
            }
            l => {
                let name = source.path.rsplit('/').next().filter(|n| !n.is_empty());
                let name = name.ok_or("the remote path is a directory (use -r)")?;
                let local = if dest_is_dir { dest_path.join(name) } else { dest_path.clone() };
                let known = l.map(|l| SourceId { size: l.entries[0].size, mtime_ns: l.entries[0].mtime_ns });
                plan.push(Download { remote: source.path.clone(), local, source: known });
            }
        }
    }
    warn_skipped(skipped);
    let mut seen = std::collections::HashSet::new();
    if let Some(d) = plan.iter().find(|d| !seen.insert(&d.local)) {
        return Err(format!("several files would be written to {}", d.local.display()).into());
    }
    let mut tally = Tally { many: plan.len() > 1, ..Default::default() };
    if !cli.force {
        plan = outdated_downloads(cli, &mut client, plan, &mut tally).await?;
    }
    plan.sort_by_key(|d| std::cmp::Reverse(d.size()));
    let items = plan.into_iter().map(|d| {
        // Files that were not listed have not been compared either.
        let skip_unchanged = !cli.force && d.source.is_none();
        let opts = PullOptions { skip_unchanged, always_compare_content: cli.checksum };
        Item::Pull { size: d.size(), remote: d.remote, local: d.local, opts }
    });
    batch::run(&mut client, items.collect(), |item, result| tally.add(cli, &item.name(), result)).await;
    client.close();
    Ok(tally.finish(cli, start))
}

fn unchanged(client: &Client, file: String, size: u64) -> TransferReport {
    TransferReport {
        file,
        status: TransferStatus::Skipped,
        file_size: size,
        transport: client.transport_name(),
        ..Default::default()
    }
}

/// Hash many files. Some may have disappeared.
async fn hash_all(files: Vec<PathBuf>) -> Result<Vec<Result<(u64, Hash), shift::TransferError>>, Error> {
    // One after the other: each uses all CPUs.
    Ok(blocking(move || Ok(files.iter().map(|f| hash_file(f)).collect())).await?)
}

/// Drop files whose local copy is up to date.
async fn outdated_downloads(
    cli: &Cli,
    client: &mut Client,
    plan: Vec<Download>,
    tally: &mut Tally,
) -> Result<Vec<Download>, Error> {
    let mut needed = Vec::new();
    let mut unclear = Vec::new();
    for d in plan {
        match d.source.map(|s| QuickCheck::new(s, &d.local)) {
            None | Some(QuickCheck::Needed) => needed.push(d),
            Some(QuickCheck::UpToDate) if !cli.checksum => {
                tally.add(cli, "", Ok(unchanged(client, d.remote.clone(), d.size())));
            }
            Some(_) => unclear.push(d),
        }
    }
    let hashes = hash_all(unclear.iter().map(|d| d.local.clone()).collect()).await?;
    let mut entries = Vec::new();
    let mut candidates = Vec::new();
    for (d, hash) in unclear.into_iter().zip(hashes) {
        match hash {
            Ok((size, hash)) => {
                entries.push(ManifestEntry { path: d.remote.clone(), size, hash });
                candidates.push(d);
            }
            Err(_) => needed.push(d),
        }
    }
    for (d, have) in candidates.into_iter().zip(client.check_manifest(&entries).await?) {
        if have {
            tally.add(cli, "", Ok(unchanged(client, d.remote.clone(), d.size())));
        } else {
            needed.push(d);
        }
    }
    Ok(needed)
}

/// Drop files the server has already. The others come with their hash if it had to be computed.
async fn outdated_uploads(
    cli: &Cli,
    client: &mut Client,
    uploads: Vec<Upload>,
    tally: &mut Tally,
) -> Result<Vec<(Upload, Option<Hash>)>, Error> {
    let files: Vec<_> =
        uploads.iter().map(|u| (u.remote.as_str(), SourceId { size: u.size, mtime_ns: u.mtime_ns })).collect();
    let checks = client.quick_check(&files).await?;
    let mut needed = Vec::new();
    let mut unclear = Vec::new();
    let mut skip = |client: &Client, u: &Upload| {
        let _ = shift::resume::delete_checkpoint(&u.local);
        tally.add(cli, "", Ok(unchanged(client, u.local.display().to_string(), u.size)));
    };
    for (u, check) in uploads.into_iter().zip(checks) {
        match check {
            QuickCheck::Needed => needed.push((u, None)),
            QuickCheck::UpToDate if !cli.checksum => skip(client, &u),
            _ => unclear.push(u),
        }
    }
    let hashes = hash_all(unclear.iter().map(|u| u.local.clone()).collect()).await?;
    let mut entries = Vec::new();
    let mut candidates = Vec::new();
    for (u, hash) in unclear.into_iter().zip(hashes) {
        match hash {
            Ok((size, hash)) => {
                entries.push(ManifestEntry { path: u.remote.clone(), size, hash });
                candidates.push((u, Some(hash)));
            }
            // The transfer will report why it cannot be read.
            Err(_) => needed.push((u, None)),
        }
    }
    for (candidate, have) in candidates.into_iter().zip(client.check_manifest(&entries).await?) {
        if have {
            skip(client, &candidate.0);
        } else {
            needed.push(candidate);
        }
    }
    needed.sort_by_key(|(u, _)| std::cmp::Reverse(u.size));
    Ok(needed)
}

async fn push(cli: &Cli, config: &Config, dest: RemotePath, uploads: Vec<Upload>) -> Result<bool, Error> {
    if uploads.is_empty() {
        return Err("no files to transfer".into());
    }
    let start = Instant::now();
    let mut client = connect(cli, config, &dest).await?;
    let mut tally = Tally { many: uploads.len() > 1, ..Default::default() };
    // Several files are compared all at once instead of with a round trip each.
    let compare_now = !cli.force && uploads.len() > 1;
    let needed = if compare_now {
        outdated_uploads(cli, &mut client, uploads, &mut tally).await?
    } else {
        uploads.into_iter().map(|u| (u, None)).collect()
    };
    let items = needed.into_iter().map(|(u, known_hash)| {
        let skip_unchanged = !cli.force && !compare_now;
        let opts = PushOptions { skip_unchanged, always_compare_content: cli.checksum, known_hash };
        Item::Push { local: u.local, remote: u.remote, size: u.size, opts }
    });
    batch::run(&mut client, items.collect(), |item, result| tally.add(cli, &item.name(), result)).await;
    client.close();
    Ok(tally.finish(cli, start))
}

fn report(cli: &Cli, r: &TransferReport) {
    if cli.json {
        println!("{}", serde_json::to_string(r).expect("report serialises"));
    }
    let file = printable(&r.file);
    let line = match r.status {
        TransferStatus::Failed => format!("{}: FAILED: {}", file, r.error.as_deref().unwrap_or_default()),
        _ if cli.json => return,
        TransferStatus::Skipped => format!("{}: unchanged, skipped ({})", file, format_bytes(r.file_size)),
        TransferStatus::Completed if cli.stats => format!(
            "{}: {} in {} ms, {:.1} MiB/s, {}, streams {}->{} ({} replaced), rtt {:.2} ms, ranges {} ({} resumed)",
            file,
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
        TransferStatus::Completed if r.bytes_reused > 0 => {
            format!("{}: done ({}, {} sent)", file, format_bytes(r.file_size), format_bytes(r.bytes))
        }
        TransferStatus::Completed => format!("{}: done ({})", file, format_bytes(r.file_size)),
    };
    // In one piece: stderr is not buffered, and there may be very many files.
    let _ = std::io::stderr().write_all(format!("{line}\n").as_bytes());
}
