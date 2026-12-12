//! Local, same-user operator controls. One length-prefixed JSON request and
//! response per connection. The client never retries an uncertain order.
use crate::domain::OrderIntent;
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fmt, fs,
    fs::{File, OpenOptions},
    io::ErrorKind,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::mpsc,
    task::{JoinHandle, JoinSet},
    time::{Instant, timeout},
};

const DIRECTORY: &str = ".control";
const MAX_FRAME: usize = 64 * 1024;
const CAPACITY: usize = 16;
const IO_TIMEOUT: Duration = Duration::from_secs(3);
const REPLY_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, clap::Subcommand)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlCommand {
    /// Buy the selected symbol with all available cash, switching positions if necessary.
    Buy { symbol: String },
    /// Sell the account's entire managed position at market.
    Sell,
    /// Buy BTC without switching out of another asset (Muse).
    MuseBuyBtc,
    /// Sell only BTC (Muse).
    MuseSellBtc,
    /// Show runtime status and account reconciliation results.
    Status,
    /// Read authenticated holdings and open orders for a broker symbol.
    Holdings { symbol: String },
    /// Read the latest broker bid, ask and observation time.
    Quote { symbol: String },
    /// Recover uncertain orders and reconcile broker positions.
    Reconcile,
    /// Reload the permitted settings from the original YAML.
    Reload,
    /// Submit a market or limit order through the running account owner.
    Submit {
        /// JSON order intent, including a stable client_order_id and decimal strings.
        #[arg(long, value_parser = parse_intent)]
        intent: OrderIntent,
    },
    /// Amend an open sell order using a new client_order_id.
    Revise {
        /// Original broker order ID.
        #[arg(long)]
        original: String,
        /// JSON limit sell intent, with quantity equal to the desired remaining size.
        #[arg(long, value_parser = parse_intent)]
        intent: OrderIntent,
    },
    /// Cancel one broker order.
    Cancel {
        /// Broker order ID.
        #[arg(long)]
        id: String,
    },
}

fn parse_intent(json: &str) -> Result<OrderIntent, String> {
    let intent: OrderIntent = serde_json::from_str(json).map_err(|e| e.to_string())?;
    intent.validate().map_err(|e| e.to_string())?;
    Ok(intent)
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", content = "message", rename_all = "snake_case")]
enum Response {
    Ok(String),
    Error(String),
}

#[derive(Debug)]
pub struct RemoteError(pub String);

impl std::error::Error for RemoteError {}

impl fmt::Display for RemoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

fn uid() -> u32 {
    // SAFETY: geteuid takes no arguments and always returns the effective UID.
    unsafe { libc::geteuid() }
}

fn socket_path(schema: &str) -> Result<PathBuf> {
    ensure!(
        !schema.is_empty()
            && schema.len() <= 63
            && schema
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        "invalid control socket schema"
    );
    // Relative paths fit the Unix socket address limit even in deep worktrees.
    Ok(Path::new(DIRECTORY).join(format!("{schema}.sock")))
}

fn check_directory() -> Result<()> {
    let dir = fs::symlink_metadata(DIRECTORY).context("cannot access the control directory")?;
    ensure!(
        dir.is_dir() && dir.uid() == uid() && dir.mode() & 0o077 == 0,
        "control directory must be owned by this user and private"
    );
    Ok(())
}

/// The control server already holds the schema lock in this owner-only directory.
pub(super) fn http_authorization(schema: &str) -> Result<String> {
    check_directory()?;
    write_authorization(socket_path(schema)?.with_extension("http-header"))
}

fn write_authorization(path: PathBuf) -> Result<String> {
    use std::io::{Read, Write};
    let mut bytes = [0u8; 40];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    let bearer = format!("Bearer {}", hex::encode(&bytes[..32]));
    let tmp = path.with_extension(format!("{}.tmp", hex::encode(&bytes[32..])));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    let publish = || -> Result<()> {
        writeln!(file, "Authorization: {bearer}")?;
        file.sync_all()?;
        fs::rename(&tmp, path)?;
        Ok(())
    };
    if let Err(error) = publish() {
        let _ = fs::remove_file(tmp);
        return Err(error);
    }
    Ok(bearer)
}

fn check_socket(path: &Path) -> Result<fs::Metadata> {
    let metadata =
        fs::symlink_metadata(path).context("cannot access the runtime control socket")?;
    ensure!(
        metadata.file_type().is_socket() && metadata.uid() == uid(),
        "unexpected object at the control socket path"
    );
    Ok(metadata)
}

async fn read_frame<T: DeserializeOwned>(stream: &mut UnixStream) -> Result<T> {
    let length = stream.read_u32().await? as usize;
    ensure!(
        length > 0 && length <= MAX_FRAME,
        "control frame length out of bounds"
    );
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    serde_json::from_slice(&body).context("invalid control message")
}

async fn write_frame<T: Serialize>(stream: &mut UnixStream, value: &T) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(
        bytes.len() <= MAX_FRAME,
        "control frame exceeds length limit"
    );
    stream.write_u32(bytes.len() as u32).await?;
    stream.write_all(&bytes).await?;
    Ok(())
}

pub struct ControlReply {
    stream: UnixStream,
    reason: Option<String>,
}

impl ControlReply {
    pub(crate) fn operator(&self) -> Result<(u32, Option<&str>)> {
        Ok((self.stream.peer_cred()?.uid(), self.reason.as_deref()))
    }

    pub async fn send(mut self, result: Result<String, String>) -> Result<()> {
        let response = match result {
            Ok(message) => Response::Ok(message),
            Err(reason) => Response::Error(reason),
        };
        timeout(IO_TIMEOUT, write_frame(&mut self.stream, &response))
            .await
            .context("control reply write timed out")?
    }
}

struct Pending {
    command: ControlCommand,
    reply: ControlReply,
    deadline: Instant,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Request {
    WithReason {
        operation: ControlCommand,
        reason: String,
    },
    Command(ControlCommand),
}

async fn receive(mut stream: UnixStream, queue: mpsc::Sender<Result<Pending>>) {
    if stream.peer_cred().map(|peer| peer.uid()).ok() != Some(uid()) {
        return;
    }
    let (command, reason) = match timeout(IO_TIMEOUT, read_frame(&mut stream)).await {
        Ok(Ok(Request::Command(command))) => (command, None),
        Ok(Ok(Request::WithReason { operation, reason }))
            if !reason.trim().is_empty() && reason.len() <= 1024 =>
        {
            (operation, Some(reason))
        }
        Ok(_) => {
            let _ = ControlReply {
                stream,
                reason: None,
            }
            .send(Err("invalid control request".into()))
            .await;
            return;
        }
        Err(_) => return,
    };
    let pending = Pending {
        command,
        reply: ControlReply { stream, reason },
        deadline: Instant::now() + REPLY_TIMEOUT,
    };
    if let Err(error) = queue.try_send(Ok(pending))
        && let Ok(pending) = error.into_inner()
    {
        let _ = pending
            .reply
            .send(Err("control queue unavailable".into()))
            .await;
    }
}

async fn listen(listener: UnixListener, queue: mpsc::Sender<Result<Pending>>) {
    let mut readers = JoinSet::new();
    loop {
        tokio::select! {
            _ = readers.join_next(), if !readers.is_empty() => (),
            result = listener.accept(), if readers.len() < CAPACITY => {
                match result {
                    Ok((stream, _)) => { readers.spawn(receive(stream, queue.clone())); }
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(error) => {
                        let _ = queue.send(Err(error.into())).await;
                        return;
                    }
                }
            }
        }
    }
}

pub struct ControlServer {
    incoming: mpsc::Receiver<Result<Pending>>,
    task: JoinHandle<()>,
    path: PathBuf,
    socket_identity: (u64, u64),
    // Keep the lock file's inode in place across restarts. Unlinking it could
    // let another owner acquire a different lock for the same socket.
    _lock: File,
}

impl ControlServer {
    pub async fn bind(schema: &str) -> Result<Self> {
        let path = socket_path(schema)?;
        let created = fs::DirBuilder::new().mode(0o700).create(DIRECTORY);
        if let Err(error) = created
            && error.kind() != ErrorKind::AlreadyExists
        {
            return Err(error.into());
        }
        check_directory()?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path.with_extension("lock"))
            .context("cannot open runtime control lock")?;
        let metadata = lock.metadata()?;
        ensure!(
            metadata.is_file() && metadata.uid() == uid() && metadata.mode() & 0o077 == 0,
            "invalid runtime control lock"
        );
        lock.try_lock()
            .context("runtime control socket already owned or unavailable")?;
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                check_socket(&path)?;
                match timeout(IO_TIMEOUT, UnixStream::connect(&path)).await {
                    Ok(Err(error)) if error.kind() == ErrorKind::ConnectionRefused => {
                        fs::remove_file(&path)?
                    }
                    _ => bail!("runtime control socket is in use or unavailable"),
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        let listener =
            UnixListener::bind(&path).context("cannot bind the runtime control socket")?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let socket = check_socket(&path)?;
        let (queue, incoming) = mpsc::channel(CAPACITY);
        Ok(Self {
            incoming,
            task: tokio::spawn(listen(listener, queue)),
            path,
            socket_identity: (socket.dev(), socket.ino()),
            _lock: lock,
        })
    }

    /// Safe to cancel and poll again from the account owner's select loop.
    pub async fn next(&mut self) -> Result<(ControlCommand, ControlReply)> {
        loop {
            let pending = self
                .incoming
                .recv()
                .await
                .context("control listener stopped")??;
            if Instant::now() < pending.deadline {
                return Ok((pending.command, pending.reply));
            }
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        self.task.abort();
        if let Ok(socket) = fs::symlink_metadata(&self.path)
            && (socket.dev(), socket.ino()) == self.socket_identity
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub async fn request(schema: &str, command: &ControlCommand) -> Result<String> {
    request_with_reason(schema, command, None).await
}

pub async fn request_with_reason(
    schema: &str,
    command: &ControlCommand,
    reason: Option<String>,
) -> Result<String> {
    let path = socket_path(schema)?;
    check_directory()?;
    check_socket(&path)?;
    let mut socket = timeout(IO_TIMEOUT, UnixStream::connect(&path))
        .await
        .context("control connection timed out")?
        .context("cannot connect to the runtime")?;
    ensure!(
        socket.peer_cred()?.uid() == uid(),
        "runtime control peer belongs to another user"
    );
    let frame = match reason {
        Some(reason) => Request::WithReason {
            operation: command.clone(),
            reason,
        },
        None => Request::Command(command.clone()),
    };
    timeout(IO_TIMEOUT, write_frame(&mut socket, &frame))
        .await
        .context("control request write timed out; check runtime status")??;
    match timeout(REPLY_TIMEOUT, read_frame(&mut socket))
        .await
        .context("control reply timed out; check runtime status before issuing another order")?
        .context("control reply unavailable; check runtime status")?
    {
        Response::Ok(message) => Ok(message),
        Response::Error(message) => Err(anyhow!(RemoteError(message))),
    }
}

#[cfg(test)]
mod http_credential_tests {
    use super::*;

    #[test]
    fn each_listener_gets_a_fresh_owner_only_credential() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("instance.http-header");
        let first = write_authorization(path.clone())?;
        let second = write_authorization(path.clone())?;
        assert!(first != second);
        assert_eq!(fs::metadata(&path)?.mode() & 0o777, 0o600);
        assert!(fs::read_to_string(path)? == format!("Authorization: {second}\n"));
        Ok(())
    }
}
