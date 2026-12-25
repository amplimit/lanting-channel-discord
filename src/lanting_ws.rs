//! WebSocket client to a lanting gateway's `/api/v1/channel` endpoint
//! (spec §3). Owns one bidirectional WS, exposes a tx/rx pair to the
//! daemon's main loop, and reconnects with backoff on disconnect.
//!
//! The connection-level protocol per spec §3.1:
//! - upgrade with `X-Adapter-Token` header
//! - send `ChannelFrame::Inbound` on user message arrival
//! - receive `ChannelFrame::Outbound` to forward to the platform
//! - resume on every connect from the last outbound seq got (`since` in the
//!   upgrade; across a restart, the last delivered, kept on disk, see
//!   [`Delivered`]): the gateway replays the replies it kept (5 minutes)
//!   that came after it, before any new one
//! - heartbeat via `ChannelFrame::Ping` / `Pong`
//! - `writing=true` in the upgrade: replies come as they are written
//!   (`ChannelFrame::Writing`, lanting issue #325) from a gateway that does so
//! - `managed=true` in the upgrade, in managed mode (lanting issue #519): the
//!   gateway sends the chat app's settings, and the connection is over the
//!   gateway's Unix socket when it runs the adapter

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context as _, Result};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tracing::{info, warn};

use crate::types::ChannelFrame;

/// Minimum / maximum reconnect backoff. The daemon never gives up —
/// transient gateway restarts are expected. 1s start, doubles on each
/// failure to a 60s ceiling.
const RECONNECT_BACKOFF_MIN: Duration = Duration::from_secs(1);
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(60);

/// Outbound queue capacity from the daemon → WS. Generous because
/// individual frames are small and the bottleneck is the WS write.
const OUTBOUND_CAPACITY: usize = 128;
/// Inbound queue capacity from WS → daemon. The Discord-side
/// outbound dispatcher is the consumer; if it falls behind the WS
/// task applies backpressure naturally.
const INBOUND_CAPACITY: usize = 128;

/// Where the gateway is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Address {
    /// Its WebSocket URL, as `lanting_gateway` or `LANTING_GATEWAY` names it.
    Url(String),
    /// Its Unix socket, `LANTING_GATEWAY_SOCKET`: what an adapter the
    /// gateway runs connects to, and the only way it gets in.
    Socket(PathBuf),
}

impl std::fmt::Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Url(url) => f.write_str(url),
            Self::Socket(path) => write!(f, "unix:{}", path.display()),
        }
    }
}

/// The URL of the upgrade over the Unix socket: the gateway takes any host.
const SOCKET_URL: &str = "ws://localhost/";

#[derive(Clone)]
pub struct WsConfig {
    pub address: Address,
    pub adapter_token: String,
    pub channel_id: String,
    pub account_id: String,
    pub delivered: Arc<Delivered>,
    /// Ask for the chat app's settings (`managed=true`).
    pub managed: bool,
}

// The token is not shown.
impl std::fmt::Debug for WsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsConfig")
            .field("address", &self.address)
            .field("channel_id", &self.channel_id)
            .field("account_id", &self.account_id)
            .field("managed", &self.managed)
            .finish_non_exhaustive()
    }
}

/// Where the daemon is in the gateway's numbering of its replies (issue
/// #23): the last one it got, to resume from when it reconnects, and where
/// a restart resumes from, kept in a file. Replies are delivered by the
/// worker of their chat, so a later one may be delivered before an earlier
/// one of a slower chat: the file keeps the last seq up to which every
/// reply was delivered, and those after it that were, which a restart
/// does not deliver again (lanting issue #325).
#[derive(Debug)]
pub struct Delivered {
    path: Option<PathBuf>,
    account_id: String,
    got: Mutex<Option<u64>>,
    marks: Mutex<Marks>,
    /// A write that failed is said once.
    warned: std::sync::atomic::AtomicBool,
}

/// What [`Delivered`] knows of the replies it was handed.
#[derive(Debug, Default)]
struct Marks {
    /// Every reply up to it was delivered.
    upto: Option<u64>,
    /// Handed to a chat's worker, not delivered yet.
    waiting: std::collections::BTreeSet<u64>,
    /// Delivered, past `upto`.
    done: std::collections::BTreeSet<u64>,
}

/// Replies past the last seq up to which all were delivered that are kept
/// as delivered at most; past that, the oldest are let go (a restart would
/// deliver them again).
const DONE_KEPT: usize = 1024;

/// What the file holds.
#[derive(serde::Serialize, serde::Deserialize)]
struct Kept {
    account_id: String,
    seq: u64,
    /// Replies past `seq` that were delivered. Absent from a file of an
    /// older daemon.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    done: Vec<u64>,
}

impl Delivered {
    /// The last seq kept at `path` for `account_id`, if any: none for a
    /// file of another account, or none at all (the first run).
    pub fn load(path: Option<PathBuf>, account_id: &str) -> Self {
        let kept = path
            .as_ref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|s| serde_json::from_str::<Kept>(&s).ok())
            .filter(|k| k.account_id == account_id);
        let marks = Marks {
            upto: kept.as_ref().map(|k| k.seq),
            waiting: std::collections::BTreeSet::new(),
            done: kept
                .as_ref()
                .map(|k| k.done.iter().copied().filter(|s| *s > k.seq).collect())
                .unwrap_or_default(),
        };
        Self {
            path,
            account_id: account_id.to_string(),
            got: Mutex::new(kept.map(|k| k.seq)),
            marks: Mutex::new(marks),
            warned: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The file of `account_id` in `dir`.
    pub fn file_in(dir: &std::path::Path, account_id: &str) -> PathBuf {
        let name: String = account_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        dir.join(format!("{name}.state.json"))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<u64>> {
        self.got
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn marks(&self) -> std::sync::MutexGuard<'_, Marks> {
        self.marks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Where to resume from on connecting: the last reply got, none on the
    /// first run, which has nothing to resume (resuming from 0 would send
    /// again every reply of the last 5 minutes).
    pub fn since(&self) -> Option<u64> {
        *self.lock()
    }

    /// The reply numbered `seq` came from the gateway. The gateway sends a
    /// connection's replies in order and replays only those after the one
    /// it resumes from, so one at or before the last got means it numbers
    /// from somewhere else now (a gateway that counts from 1 restarted, or
    /// its clock went back): taken all the same, from there on.
    pub fn got(&self, seq: u64) {
        let mut got = self.lock();
        if let Some(last) = *got
            && seq <= last
        {
            warn!(
                seq,
                last,
                "the gateway numbers its replies from an earlier point now (it restarted, or \
                 its clock went back); delivering them"
            );
        }
        *got = Some(seq);
    }

    /// Whether the reply numbered `seq` was delivered already, before a
    /// restart: one the gateway replays as it resumes from an earlier one,
    /// not to be delivered again.
    pub fn delivered_already(&self, seq: u64) -> bool {
        self.marks().done.contains(&seq)
    }

    /// The reply numbered `seq` was handed to its chat's worker.
    pub fn handed(&self, seq: u64) {
        self.marks().waiting.insert(seq);
    }

    /// The reply numbered `seq` was delivered: kept, the file replaced
    /// whole so a crash leaves the old one or the new one.
    pub fn mark(&self, seq: u64) {
        let kept = {
            let mut marks = self.marks();
            marks.waiting.remove(&seq);
            marks.done.insert(seq);
            let last_done = marks.done.last().copied().unwrap_or(seq);
            let upto = match marks.waiting.first() {
                Some(first) => first.saturating_sub(1),
                None => last_done,
            };
            // A gateway that numbers from an earlier point is followed, as
            // `got` does.
            let upto = match marks.upto {
                Some(old) if upto < old && !marks.waiting.is_empty() => old,
                _ => upto,
            };
            marks.upto = Some(upto);
            marks.done.retain(|s| *s > upto);
            while marks.done.len() > DONE_KEPT {
                marks.done.pop_first();
            }
            Kept {
                account_id: self.account_id.clone(),
                seq: upto,
                done: marks.done.iter().copied().collect(),
            }
        };
        let Some(path) = &self.path else {
            return;
        };
        let mut tmp = path.clone().into_os_string();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        let written = serde_json::to_string(&kept)
            .map_err(std::io::Error::other)
            .and_then(|body| {
                std::fs::write(&tmp, body)?;
                std::fs::rename(&tmp, path)
            });
        if let Err(e) = written
            && !self.warned.swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            warn!(
                path = %path.display(),
                error = %e,
                "could not keep the last reply delivered; a restart will not resume from it \
                 (set StateDirectory= in the unit, or --state)"
            );
        }
    }
}

/// Handle held by the daemon to push frames into the WS and read
/// incoming frames out. A single `WsClient` survives reconnects —
/// internally it loops over `connect → run → backoff → reconnect`.
pub struct WsClient {
    /// Daemon → WS. Send `ChannelFrame::Inbound` (and the rare
    /// `Ping`) here.
    pub outbound_tx: mpsc::Sender<ChannelFrame>,
    /// WS → daemon. Receive `ChannelFrame::Outbound` (and rare
    /// `Pong`) here.
    pub inbound_rx: mpsc::Receiver<ChannelFrame>,
}

impl WsClient {
    /// Spawn the connection-management task and return a handle. The
    /// task runs forever, reconnecting with backoff. Caller drives
    /// graceful shutdown by dropping its end of `outbound_tx` — that
    /// closes the channel; the WS task observes EOF and exits.
    pub fn spawn(cfg: WsConfig) -> Self {
        let (outbound_tx, outbound_rx) = mpsc::channel::<ChannelFrame>(OUTBOUND_CAPACITY);
        let (inbound_tx, inbound_rx) = mpsc::channel::<ChannelFrame>(INBOUND_CAPACITY);
        tokio::spawn(connection_loop(cfg, outbound_rx, inbound_tx));
        Self {
            outbound_tx,
            inbound_rx,
        }
    }
}

/// Forever-loop: connect, run one session, reconnect on error with
/// exponential backoff. Exits cleanly only when both mpsc ends are
/// closed (caller dropped `outbound_tx`).
async fn connection_loop(
    cfg: WsConfig,
    mut outbound_rx: mpsc::Receiver<ChannelFrame>,
    inbound_tx: mpsc::Sender<ChannelFrame>,
) {
    let mut backoff = RECONNECT_BACKOFF_MIN;
    loop {
        match connect(&cfg).await {
            Ok(ws) => {
                info!(
                    gateway = %cfg.address,
                    channel = %cfg.channel_id,
                    account = %cfg.account_id,
                    since = ?cfg.delivered.since(),
                    managed = cfg.managed,
                    "lanting WS connected"
                );
                backoff = RECONNECT_BACKOFF_MIN;

                let outcome = match ws {
                    Connected::Tcp(ws) => {
                        run_session(*ws, &mut outbound_rx, &inbound_tx, &cfg.delivered).await
                    }
                    Connected::Unix(ws) => {
                        run_session(*ws, &mut outbound_rx, &inbound_tx, &cfg.delivered).await
                    }
                };
                match outcome {
                    SessionEnd::OutboundClosed => {
                        info!("lanting WS: outbound channel closed; daemon shutting down");
                        return;
                    }
                    SessionEnd::WsClosed => {
                        warn!("lanting WS: connection lost; will reconnect");
                    }
                    SessionEnd::WsError(e) => {
                        warn!(error = %e, "lanting WS: error on connection; will reconnect");
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, backoff_s = backoff.as_secs(), "lanting WS: connect failed; backing off");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(RECONNECT_BACKOFF_MAX);
    }
}

/// A connection to the gateway, over TCP or its Unix socket.
enum Connected {
    Tcp(Box<WebSocketStream<MaybeTlsStream<TcpStream>>>),
    Unix(Box<WebSocketStream<UnixStream>>),
}

async fn connect(cfg: &WsConfig) -> Result<Connected> {
    let req = upgrade_request(cfg)?;
    match &cfg.address {
        Address::Url(_) => {
            let (ws, _resp) = tokio_tungstenite::connect_async(req)
                .await
                .context("WS upgrade")?;
            Ok(Connected::Tcp(Box::new(ws)))
        }
        Address::Socket(path) => {
            let stream = UnixStream::connect(path)
                .await
                .with_context(|| format!("connecting to {}", path.display()))?;
            let (ws, _resp) = tokio_tungstenite::client_async(req, stream)
                .await
                .context("WS upgrade")?;
            Ok(Connected::Unix(Box::new(ws)))
        }
    }
}

/// The upgrade to `/api/v1/channel` per spec §3.1, with the adapter token.
fn upgrade_request(
    cfg: &WsConfig,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    let base = match &cfg.address {
        Address::Url(url) => url.as_str(),
        Address::Socket(_) => SOCKET_URL,
    };
    let mut url =
        url::Url::parse(base).with_context(|| format!("parse lanting_gateway URL {base:?}"))?;
    // Replace any existing path; spec mandates `/api/v1/channel`.
    url.set_path("/api/v1/channel");
    // Replies are shown as they are written (lanting issue #325): a gateway
    // that knows it sends them so, an older one ignores it.
    url.query_pairs_mut()
        .clear()
        .append_pair("channel", &cfg.channel_id)
        .append_pair("account", &cfg.account_id)
        .append_pair("writing", "true");
    // The replies kept for it while it was away come first, before any new
    // one: the gateway starts the replay as it registers the connection.
    if let Some(since) = cfg.delivered.since() {
        url.query_pairs_mut()
            .append_pair("since", &since.to_string());
    }
    // The chat app's settings, which only a chat app the gateway keeps has
    // (lanting issue #519).
    if cfg.managed {
        url.query_pairs_mut().append_pair("managed", "true");
    }

    let mut req = url
        .as_str()
        .into_client_request()
        .context("build WS upgrade request")?;
    req.headers_mut().insert(
        "X-Adapter-Token",
        HeaderValue::from_str(&cfg.adapter_token)
            .context("adapter_token contains non-ASCII or control chars")?,
    );
    Ok(req)
}

enum SessionEnd {
    /// Caller dropped the outbound mpsc — daemon is shutting down.
    OutboundClosed,
    /// WS closed cleanly (server-initiated or peer-initiated).
    WsClosed,
    /// WS errored mid-flight.
    WsError(tokio_tungstenite::tungstenite::Error),
}

async fn run_session<S: AsyncRead + AsyncWrite + Unpin>(
    ws: WebSocketStream<S>,
    outbound_rx: &mut mpsc::Receiver<ChannelFrame>,
    inbound_tx: &mpsc::Sender<ChannelFrame>,
    delivered: &Delivered,
) -> SessionEnd {
    let (mut sink, mut stream) = ws.split();
    loop {
        tokio::select! {
            // Outbound: daemon → WS
            maybe_frame = outbound_rx.recv() => {
                let Some(frame) = maybe_frame else {
                    // Caller dropped the sender; clean shutdown.
                    let _ = sink.send(Message::Close(None)).await;
                    return SessionEnd::OutboundClosed;
                };
                let s = match serde_json::to_string(&frame) {
                    Ok(s) => s,
                    Err(e) => {
                        warn!(error = %e, "lanting WS: serialize ChannelFrame failed; skipping");
                        continue;
                    }
                };
                if let Err(e) = sink.send(Message::Text(s.into())).await {
                    return SessionEnd::WsError(e);
                }
            }
            // Inbound: WS → daemon
            maybe_msg = stream.next() => {
                let msg = match maybe_msg {
                    Some(Ok(m)) => m,
                    Some(Err(e)) => return SessionEnd::WsError(e),
                    None => return SessionEnd::WsClosed,
                };
                match msg {
                    Message::Text(t) => {
                        let parsed: ChannelFrame = match serde_json::from_str(&t) {
                            Ok(f) => f,
                            Err(e) => {
                                // Not the parser's message: it may quote a
                                // value of the frame, such as a secret.
                                warn!(
                                    category = ?e.classify(),
                                    line = e.line(),
                                    column = e.column(),
                                    "lanting WS: malformed frame; skipping"
                                );
                                continue;
                            }
                        };
                        if let ChannelFrame::Outbound(o) = &parsed {
                            delivered.got(o.seq);
                        }
                        // If the daemon's consumer is gone, EOF the
                        // session — shutdown is in progress.
                        if inbound_tx.send(parsed).await.is_err() {
                            return SessionEnd::OutboundClosed;
                        }
                    }
                    Message::Close(_) => return SessionEnd::WsClosed,
                    // Control frames — tungstenite auto-responds to
                    // protocol-level Pings; we don't need to.
                    Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("lanting-dc-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_first_run_resumes_from_nothing() {
        let d = dir("first");
        let delivered = Delivered::load(Some(Delivered::file_in(&d, "bot")), "bot");
        assert_eq!(delivered.since(), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_restart_resumes_from_the_last_delivered() {
        let d = dir("restart");
        let path = Delivered::file_in(&d, "bot");
        let delivered = Delivered::load(Some(path.clone()), "bot");
        for seq in [41, 42, 43] {
            delivered.got(seq);
        }
        delivered.mark(41);
        delivered.mark(42);
        // A reconnect resumes from the last got: 43 is waiting to go out.
        assert_eq!(delivered.since(), Some(43));
        // A restart, from the last delivered: 43 was lost with the process.
        let again = Delivered::load(Some(path.clone()), "bot");
        assert_eq!(again.since(), Some(42));
        // A file of another account is not this one's.
        assert_eq!(Delivered::load(Some(path), "other").since(), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_gateway_numbering_from_earlier_is_followed() {
        let d = dir("earlier");
        let path = Delivered::file_in(&d, "bot");
        let delivered = Delivered::load(Some(path.clone()), "bot");
        delivered.got(500);
        delivered.mark(500);
        // A gateway counting from 1 restarted.
        delivered.got(1);
        delivered.mark(1);
        assert_eq!(delivered.since(), Some(1));
        assert_eq!(Delivered::load(Some(path), "bot").since(), Some(1));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_reply_of_a_slower_chat_is_resumed_from_and_those_after_it_are_not_sent_again() {
        let d = dir("chats");
        let path = Delivered::file_in(&d, "bot");
        let delivered = Delivered::load(Some(path.clone()), "bot");
        for seq in [10, 11, 12] {
            delivered.got(seq);
            delivered.handed(seq);
        }
        // 10 waits in a slow chat while 11 and 12 go in others.
        delivered.mark(11);
        delivered.mark(12);
        let again = Delivered::load(Some(path.clone()), "bot");
        assert_eq!(again.since(), Some(9), "10 is sent again after a restart");
        assert!(!again.delivered_already(10));
        assert!(again.delivered_already(11) && again.delivered_already(12));
        delivered.mark(10);
        let again = Delivered::load(Some(path), "bot");
        assert_eq!(again.since(), Some(12));
        assert!(!again.delivered_already(11), "nothing past it to skip");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn accounts_keep_files_of_their_own() {
        let d = dir("accounts");
        assert_ne!(Delivered::file_in(&d, "a/b"), Delivered::file_in(&d, "c"));
        assert_eq!(
            Delivered::file_in(&d, "../x").file_name().unwrap(),
            "___x.state.json"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_file_that_cannot_be_written_keeps_the_seqs_in_memory() {
        let delivered = Delivered::load(
            Some(PathBuf::from("/nonexistent/dir/bot.state.json")),
            "bot",
        );
        delivered.got(5);
        delivered.mark(5);
        delivered.mark(6);
        assert_eq!(delivered.since(), Some(5));
        let d = dir("garbled");
        let garbled = d.join("bot.state.json");
        std::fs::write(&garbled, "not json").unwrap();
        assert_eq!(Delivered::load(Some(garbled), "bot").since(), None);
        let _ = std::fs::remove_dir_all(&d);
    }
}
