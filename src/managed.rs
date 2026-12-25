//! Managed mode (lanting issue #519): the gateway keeps the chat app's
//! settings and its bot token, and runs the adapter as a systemd instance,
//! `lanting-channel-discord@<id>.service`. Started with no config file and
//! `LANTING_MANAGED=1`, the adapter reads where the gateway is and its
//! adapter token from the environment, asks for the settings on the upgrade
//! (`managed=true`), and connects to Discord only once they came with a bot
//! token. It tells the gateway how the Discord side is doing (`status`),
//! never with a secret in it.
//!
//! Newer settings before the Discord side runs (no token yet, a token
//! Discord refused, Discord not reachable) are tried at once. Once it runs,
//! newer settings with the same token are only acknowledged, and a new
//! token (also with the same revision, as when it was withheld before) ends
//! the adapter with exit code 75, for systemd to start it again
//! (`Restart=always`): the new session is sent the new settings as it opens.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{info, warn};

use crate::lanting_ws::{Address, WsClient, WsConfig};
use crate::types::{ChannelFrame, ChannelSettings, ChannelState, ChannelStatus};

/// `1` asks for managed mode.
pub const MANAGED: &str = "LANTING_MANAGED";
const CHANNEL: &str = "LANTING_CHANNEL_ID";
const ACCOUNT: &str = "LANTING_ACCOUNT_ID";
const SOCKET: &str = "LANTING_GATEWAY_SOCKET";
const GATEWAY: &str = "LANTING_GATEWAY";
const TOKEN: &str = "LANTING_ADAPTER_TOKEN";

/// The secret of a Discord chat app, as the gateway names it.
const BOT_TOKEN: &str = "bot_token";

/// Frames the gateway sent before the Discord side runs that are held for
/// it, at most; past that the oldest go (a restart gets them again from the
/// gateway, within the 5 minutes it keeps them).
const HELD: usize = 512;
/// Frames waiting for the Discord side, as [`crate::lanting_ws`] queues them.
const FRAMES: usize = 128;
/// How long a Discord that could not be reached is left before it is tried
/// again.
const RETRY: Duration = Duration::from_secs(5);
/// What the last status is given to reach the gateway before the adapter
/// exits.
const FLUSH: Duration = Duration::from_secs(1);
/// The longest error sent, in characters.
const ERROR_CHARS: usize = 500;

/// The exit code that has systemd start the adapter again with the settings
/// that changed: `EX_TEMPFAIL`, as the other adapters exit.
pub const RESTART_CODE: u8 = 75;

/// The chat app's settings changed under a running Discord side: the
/// adapter exits with [`RESTART_CODE`] for systemd to start it with them.
#[derive(Debug)]
pub struct Restart {
    pub revision: u64,
}

impl std::fmt::Display for Restart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the chat app's settings changed (revision {}): exiting for systemd to start the \
             adapter with them",
            self.revision
        )
    }
}

impl std::error::Error for Restart {}

/// Whether the environment asks for managed mode: `LANTING_MANAGED` is `1`
/// or `true`; `0`, `false` or empty is as if it were not set.
pub fn requested(get: impl Fn(&str) -> Option<String>) -> Result<bool> {
    let value = get(MANAGED).unwrap_or_default();
    let value = value.trim();
    if value.is_empty() || value == "0" || value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else if value == "1" || value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else {
        bail!("{MANAGED} is {value:?}: set it to 1, or leave it out")
    }
}

/// What the gateway's environment file gives the adapter.
pub struct Env {
    pub address: Address,
    pub adapter_token: String,
    pub channel_id: String,
    pub account_id: String,
}

// The token is not shown.
impl std::fmt::Debug for Env {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Env")
            .field("address", &self.address)
            .field("channel_id", &self.channel_id)
            .field("account_id", &self.account_id)
            .finish_non_exhaustive()
    }
}

impl Env {
    /// From the environment, as `get` reads it. The gateway's Unix socket
    /// when `LANTING_GATEWAY_SOCKET` names one, else `LANTING_GATEWAY`.
    pub fn read(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let given = |name: &str| {
            get(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let need = |name: &str| {
            given(name).with_context(|| {
                format!("{name} is not set: in managed mode ({MANAGED}=1) the gateway sets it")
            })
        };
        let channel_id = need(CHANNEL)?;
        let account_id = need(ACCOUNT)?;
        let adapter_token = need(TOKEN)?;
        for (name, value) in [(CHANNEL, &channel_id), (ACCOUNT, &account_id)] {
            if value.contains('|') {
                bail!("{name} must not contain `|` (channel_id codec separator); got {value:?}");
            }
        }
        let address = match (given(SOCKET), given(GATEWAY)) {
            (Some(socket), _) => Address::Socket(socket.into()),
            (None, Some(url)) => Address::Url(url),
            (None, None) => bail!("neither {SOCKET} nor {GATEWAY} is set: where is the gateway?"),
        };
        Ok(Self {
            address,
            adapter_token,
            channel_id,
            account_id,
        })
    }
}

/// What the platform made of a bot token.
pub enum Checked<T> {
    /// Taken: what the Discord side runs with.
    Taken(T),
    /// Refused (401).
    Refused,
    /// Not known: the platform could not be reached, or answered otherwise.
    Failed(anyhow::Error),
}

/// The gateway's side of the WebSocket, for the platform.
pub struct Link {
    pub to_lanting: mpsc::Sender<ChannelFrame>,
    pub from_lanting: mpsc::Receiver<ChannelFrame>,
}

/// The platform's side of the adapter.
pub trait Platform {
    type Ready;
    /// What the platform makes of `token`.
    fn check(&self, token: &str) -> impl Future<Output = Checked<Self::Ready>>;
    /// Runs the platform's side with `token` until it ends, which is an
    /// error; it reports `connected` (and what keeps it from the platform)
    /// on `status`.
    fn serve(
        &self,
        token: String,
        ready: Self::Ready,
        link: Link,
        status: Arc<Reporter>,
    ) -> impl Future<Output = Result<()>>;
}

/// Tells the gateway how the Discord side is doing, with the revision of the
/// settings it runs with, and nothing it was given as a secret.
pub struct Reporter {
    account_id: String,
    to_lanting: mpsc::Sender<ChannelFrame>,
    shown: Mutex<Shown>,
}

struct Shown {
    revision: Option<u64>,
    last: Option<ChannelStatus>,
    /// Taken out of every error: the adapter token and each bot token sent.
    secrets: Vec<String>,
}

impl Reporter {
    pub fn new(
        account_id: &str,
        to_lanting: mpsc::Sender<ChannelFrame>,
        adapter_token: &str,
    ) -> Self {
        Self {
            account_id: account_id.to_string(),
            to_lanting,
            shown: Mutex::new(Shown {
                revision: None,
                last: None,
                secrets: vec![adapter_token.to_string()],
            }),
        }
    }

    fn shown(&self) -> std::sync::MutexGuard<'_, Shown> {
        self.shown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The settings of `revision` are those run with, with `token`.
    fn runs(&self, revision: u64, token: Option<&str>) {
        let mut shown = self.shown();
        shown.revision = Some(revision);
        if let Some(token) = token
            && !shown.secrets.iter().any(|s| s == token)
        {
            shown.secrets.push(token.to_string());
        }
    }

    /// The Discord side is in `state`, for `error`: sent unless it is what
    /// was sent last.
    pub async fn report(&self, state: ChannelState, error: Option<&str>) {
        let status = {
            let mut shown = self.shown();
            let status = ChannelStatus {
                account_id: self.account_id.clone(),
                state,
                error: error.map(|e| redact(e, &shown.secrets)),
                revision: shown.revision,
            };
            if shown.last.as_ref() == Some(&status) {
                return;
            }
            shown.last = Some(status.clone());
            status
        };
        self.send(status).await;
    }

    /// The last status again, with the revision run with now: for a
    /// session that opened since, or newer settings that changed nothing.
    async fn again(&self) {
        let status = {
            let mut shown = self.shown();
            let revision = shown.revision;
            let Some(last) = shown.last.as_mut() else {
                return;
            };
            last.revision = revision;
            last.clone()
        };
        self.send(status).await;
    }

    async fn send(&self, status: ChannelStatus) {
        if self
            .to_lanting
            .send(ChannelFrame::Status(status))
            .await
            .is_err()
        {
            warn!("lanting WS: closed; a status was not sent");
        }
    }
}

/// `text` on one line, cut short, with each of `secrets` in it replaced, as
/// it is and percent-encoded or in base64, and anything shaped like a
/// Discord bot token.
fn redact(text: &str, secrets: &[String]) -> String {
    let mut text = text.replace(['\n', '\r'], " ");
    let mut forms: Vec<String> = secrets
        .iter()
        .filter(|s| !s.is_empty())
        .flat_map(|s| encodings(s))
        .collect();
    // The longest first, so that no part of one is left of another.
    forms.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    forms.dedup();
    for form in &forms {
        text = text.replace(form.as_str(), "[secret]");
    }
    let mut text = redact_shaped(&text);
    if text.chars().count() > ERROR_CHARS {
        text = text.chars().take(ERROR_CHARS).collect();
    }
    text
}

/// The ways `secret` may be written in an error: as it is, percent-encoded
/// (upper and lower case), and in base64 (standard and URL-safe, padded and
/// not), also as `Bot <secret>` is.
fn encodings(secret: &str) -> Vec<String> {
    let mut forms = vec![secret.to_string()];
    forms.push(percent(secret, b"0123456789ABCDEF"));
    forms.push(percent(secret, b"0123456789abcdef"));
    for raw in [secret.to_string(), format!("Bot {secret}")] {
        for alphabet in [BASE64, BASE64_URL] {
            let encoded = base64(raw.as_bytes(), alphabet);
            forms.push(encoded.trim_end_matches('=').to_string());
            forms.push(encoded);
        }
    }
    // Too short to be told from other text: only the secret itself.
    forms.retain(|f| f == secret || f.len() >= 8);
    forms
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn percent(text: &str, hex: &[u8; 16]) -> String {
    let mut out = String::with_capacity(text.len());
    for &b in text.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(hex[usize::from(b >> 4)]));
            out.push(char::from(hex[usize::from(b & 0x0f)]));
        }
    }
    out
}

fn base64(bytes: &[u8], alphabet: &[u8; 64]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let [a, b, c] = [0, 1, 2].map(|i| chunk.get(i).copied().unwrap_or(0));
        let sextets = [
            a >> 2,
            ((a & 0x03) << 4) | (b >> 4),
            ((b & 0x0f) << 2) | (c >> 6),
            c & 0x3f,
        ];
        for (i, sextet) in sextets.into_iter().enumerate() {
            if i <= chunk.len() {
                out.push(char::from(alphabet[usize::from(sextet)]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// `text` with each run shaped like a Discord bot token replaced: the bot's
/// id, a timestamp and an HMAC, in base64 and joined by dots. The gateway
/// does not know the platform's tokens, so it cannot take out one it was
/// not sent.
fn redact_shaped(text: &str) -> String {
    let token_byte = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.');
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut kept = 0;
    let mut i = 0;
    while i < bytes.len() {
        if !token_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && token_byte(bytes[i]) {
            i += 1;
        }
        // Every byte of a run is ASCII, so its ends are char boundaries.
        let run = &text[start..i];
        let inner = run.trim_matches('.');
        if looks_like_bot_token(inner) {
            let from = start + (run.len() - run.trim_start_matches('.').len());
            out.push_str(&text[kept..from]);
            out.push_str("[secret]");
            kept = from + inner.len();
        }
    }
    out.push_str(&text[kept..]);
    out
}

/// Three parts in a row, joined by dots, as long as a bot token's are.
fn looks_like_bot_token(run: &str) -> bool {
    let parts: Vec<&str> = run.split('.').collect();
    parts.windows(3).any(|w| {
        (18..=40).contains(&w[0].len()) && (5..=10).contains(&w[1].len()) && w[2].len() >= 25
    })
}

/// The bot token of `settings`, or why there is none.
fn token_of(settings: &ChannelSettings) -> Result<String, String> {
    if let Some(why) = &settings.withheld {
        return Err(format!("the gateway did not send the bot token: {why}"));
    }
    let token = settings
        .secrets
        .get(BOT_TOKEN)
        .map(String::as_str)
        .map(str::trim)
        .map(|t| t.strip_prefix("Bot ").unwrap_or(t).trim())
        .unwrap_or_default();
    if token.is_empty() {
        return Err("the bot token is not set: set it on the chat app's page".into());
    }
    Ok(token.to_string())
}

/// Whether `current` is to be run with in place of the settings of
/// `revision`, run with `token`: newer ones, or the same revision with a bot
/// token other than `token` (as a session sent it that the token was
/// withheld from before).
fn is_new(current: &ChannelSettings, revision: u64, token: Option<&str>) -> bool {
    current.revision > revision
        || (current.revision == revision
            && token_of(current).is_ok_and(|t| Some(t.as_str()) != token))
}

/// Runs the adapter in managed mode until it ends: newer settings with
/// another token, or the platform's side ending, which are errors.
pub async fn run<P: Platform>(platform: P, ws: WsConfig) -> Result<()> {
    let account_id = ws.account_id.clone();
    let adapter_token = ws.adapter_token.clone();
    let WsClient {
        outbound_tx,
        inbound_rx,
    } = WsClient::spawn(ws);
    let status = Arc::new(Reporter::new(
        &account_id,
        outbound_tx.clone(),
        &adapter_token,
    ));
    let (settings_tx, mut settings) = watch::channel(None);
    let (start, started) = oneshot::channel();
    tokio::spawn(route(inbound_rx, account_id, settings_tx, started));

    let (token, revision, ready) = take_token(&platform, &mut settings, &status).await?;
    let (frames_tx, frames_rx) = mpsc::channel(FRAMES);
    if start.send(frames_tx).is_err() {
        bail!("the gateway's frames ended");
    }
    let link = Link {
        to_lanting: outbound_tx,
        from_lanting: frames_rx,
    };
    let serving = platform.serve(token.clone(), ready, link, Arc::clone(&status));
    tokio::select! {
        ended = serving => {
            // Its last status goes out before the adapter exits.
            tokio::time::sleep(FLUSH).await;
            match ended {
                Ok(()) => bail!("the Discord side ended"),
                Err(e) => Err(e),
            }
        }
        changed = follow(&mut settings, &status, revision, &token) => changed,
    }
}

/// The settings to run with, the first or newer ones, until the platform
/// takes their token: the token, their revision and what it made of it.
async fn take_token<P: Platform>(
    platform: &P,
    settings: &mut watch::Receiver<Option<ChannelSettings>>,
    status: &Reporter,
) -> Result<(String, u64, P::Ready)> {
    let mut tried: Option<(u64, Option<String>)> = None;
    loop {
        let last = tried.as_ref().map(|(r, t)| (*r, t.as_deref()));
        let current = next(settings, last, status).await?;
        let token = token_of(&current);
        tried = Some((current.revision, token.clone().ok()));
        let token = match token {
            Ok(token) => token,
            Err(why) => {
                status.runs(current.revision, None);
                warn!(revision = current.revision, "managed: {why}");
                status.report(ChannelState::Failed, Some(&why)).await;
                continue;
            }
        };
        status.runs(current.revision, Some(&token));
        info!(
            revision = current.revision,
            "managed: settings came; connecting to Discord"
        );
        status.report(ChannelState::Connecting, None).await;
        loop {
            let checked = tokio::select! {
                checked = platform.check(&token) => checked,
                () = newer(settings, current.revision, &token, status) => break,
            };
            match checked {
                Checked::Taken(ready) => return Ok((token, current.revision, ready)),
                Checked::Refused => {
                    warn!(
                        revision = current.revision,
                        "managed: Discord refused the bot token; waiting for new settings"
                    );
                    status
                        .report(
                            ChannelState::AuthFailed,
                            Some(
                                "Discord refused the bot token: copy it again from the \
                                 Developer Portal (Bot, Reset Token)",
                            ),
                        )
                        .await;
                    break;
                }
                Checked::Failed(e) => {
                    let why = format!("could not reach Discord: {e:#}");
                    status.report(ChannelState::Failed, Some(&why)).await;
                    warn!(
                        revision = current.revision,
                        retry_s = RETRY.as_secs(),
                        "managed: could not reach Discord; trying again"
                    );
                    tokio::select! {
                        () = tokio::time::sleep(RETRY) => {}
                        () = newer(settings, current.revision, &token, status) => break,
                    }
                }
            }
        }
    }
}

/// The settings to try: the first, or the first new beside those `tried`
/// (their revision and token, see [`is_new`]). Those sent again meanwhile
/// (a session that opened since) get the last status.
async fn next(
    settings: &mut watch::Receiver<Option<ChannelSettings>>,
    tried: Option<(u64, Option<&str>)>,
    status: &Reporter,
) -> Result<ChannelSettings> {
    let mut waited = false;
    loop {
        if waited {
            settings
                .changed()
                .await
                .context("the gateway's frames ended")?;
        }
        let sent = settings.borrow_and_update().clone();
        if let Some(current) = sent {
            if tried.is_none_or(|(revision, token)| is_new(&current, revision, token)) {
                return Ok(current);
            }
            // Those seen already were answered.
            if waited {
                status.again().await;
            }
        }
        waited = true;
    }
}

/// Once settings new beside those of `revision`, tried with `token`, came;
/// those sent again meanwhile get the last status.
async fn newer(
    settings: &mut watch::Receiver<Option<ChannelSettings>>,
    revision: u64,
    token: &str,
    status: &Reporter,
) {
    loop {
        if settings.changed().await.is_err() {
            // No more: `next` says so.
            return;
        }
        let new = settings
            .borrow()
            .as_ref()
            .is_some_and(|s| is_new(s, revision, Some(token)));
        if new {
            return;
        }
        status.again().await;
    }
}

/// While the Discord side runs with `token`: newer settings with the same
/// token are acknowledged; with another one, or none, the adapter ends
/// ([`Restart`]), as it does for the same revision with another token.
async fn follow(
    settings: &mut watch::Receiver<Option<ChannelSettings>>,
    status: &Reporter,
    mut revision: u64,
    token: &str,
) -> Result<()> {
    loop {
        settings
            .changed()
            .await
            .context("the gateway's frames ended")?;
        let Some(current) = settings.borrow_and_update().clone() else {
            continue;
        };
        if is_new(&current, revision, Some(token)) {
            if token_of(&current).ok().as_deref() != Some(token) {
                info!(
                    revision = current.revision,
                    "managed: the chat app's settings changed; exiting for systemd to start \
                     the adapter with them"
                );
                return Err(Restart {
                    revision: current.revision,
                }
                .into());
            }
            revision = current.revision;
            status.runs(revision, Some(token));
            info!(revision, "managed: newer settings with the same bot token");
        }
        status.again().await;
    }
}

/// The gateway's frames: settings to the watch, the others to the Discord
/// side, held until it runs (the latest command menu first).
async fn route(
    mut from_ws: mpsc::Receiver<ChannelFrame>,
    account_id: String,
    settings: watch::Sender<Option<ChannelSettings>>,
    mut start: oneshot::Receiver<mpsc::Sender<ChannelFrame>>,
) {
    let mut to_platform: Option<mpsc::Sender<ChannelFrame>> = None;
    let mut commands: Option<ChannelFrame> = None;
    let mut held: VecDeque<ChannelFrame> = VecDeque::new();
    let mut dropped = false;
    loop {
        tokio::select! {
            given = &mut start, if to_platform.is_none() => {
                let Ok(to) = given else {
                    return;
                };
                for frame in commands.take().into_iter().chain(held.drain(..)) {
                    if to.send(frame).await.is_err() {
                        return;
                    }
                }
                to_platform = Some(to);
            }
            frame = from_ws.recv() => {
                let Some(frame) = frame else {
                    return;
                };
                match frame {
                    ChannelFrame::Settings(s) if s.account_id == account_id => {
                        settings.send_replace(Some(s));
                    }
                    ChannelFrame::Settings(s) => {
                        warn!(
                            account = %s.account_id,
                            "managed: settings of another account; dropped"
                        );
                    }
                    frame => {
                        if let Some(to) = &to_platform {
                            if to.send(frame).await.is_err() {
                                return;
                            }
                        } else if matches!(frame, ChannelFrame::Commands(_)) {
                            commands = Some(frame);
                        } else {
                            if held.len() == HELD {
                                held.pop_front();
                                if !dropped {
                                    dropped = true;
                                    warn!(
                                        "managed: more frames came before Discord was reached \
                                         than are held; the oldest are dropped"
                                    );
                                }
                            }
                            held.push_back(frame);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::path::PathBuf;

    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio::net::{UnixListener, UnixStream};
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    use crate::lanting_ws::Delivered;

    const ADAPTER_TOKEN: &str = "adapter-SECRET-0001";

    /// A platform that takes every token but those it is told to refuse,
    /// and fails on those starting with `flaky`, naming them.
    #[derive(Clone, Default)]
    struct Mock {
        refused: Vec<String>,
        checked: Arc<Mutex<Vec<String>>>,
        served: Arc<Mutex<Vec<String>>>,
        frames: Arc<Mutex<Vec<ChannelFrame>>>,
    }

    impl Platform for Mock {
        type Ready = ();

        fn check(&self, token: &str) -> impl Future<Output = Checked<()>> {
            self.checked.lock().unwrap().push(token.to_string());
            let checked = if self.refused.iter().any(|r| r == token) {
                Checked::Refused
            } else if token.starts_with("flaky") {
                Checked::Failed(anyhow::anyhow!("Discord did not answer for {token}"))
            } else {
                Checked::Taken(())
            };
            async move { checked }
        }

        fn serve(
            &self,
            token: String,
            (): (),
            mut link: Link,
            status: Arc<Reporter>,
        ) -> impl Future<Output = Result<()>> {
            let served = Arc::clone(&self.served);
            let frames = Arc::clone(&self.frames);
            async move {
                served.lock().unwrap().push(token);
                status.report(ChannelState::Connected, None).await;
                while let Some(frame) = link.from_lanting.recv().await {
                    frames.lock().unwrap().push(frame);
                }
                bail!("the gateway's frames ended")
            }
        }
    }

    fn socket(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "lanting-dc-managed-{name}-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn config(path: &std::path::Path) -> WsConfig {
        WsConfig {
            address: Address::Socket(path.to_path_buf()),
            adapter_token: ADAPTER_TOKEN.into(),
            channel_id: "discord".into(),
            account_id: "sales".into(),
            delivered: Arc::new(Delivered::load(None, "sales")),
            managed: true,
        }
    }

    /// The mock gateway's side of one session, with every frame it got.
    struct Session {
        ws: WebSocketStream<UnixStream>,
        got: Vec<String>,
    }

    impl Session {
        /// The adapter's upgrade, checked as the gateway would.
        async fn accept(listener: &UnixListener) -> Self {
            let (stream, _) = listener.accept().await.unwrap();
            let asked = Arc::new(Mutex::new(None));
            let seen = Arc::clone(&asked);
            // Its error is tungstenite's refusal, as its callback has it.
            #[allow(clippy::result_large_err)]
            let look = move |req: &Request, resp: Response| {
                let token = req
                    .headers()
                    .get("X-Adapter-Token")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                *seen.lock().unwrap() = Some((req.uri().to_string(), token));
                Ok(resp)
            };
            let ws = tokio_tungstenite::accept_hdr_async(stream, look)
                .await
                .unwrap();
            let (uri, token) = asked.lock().unwrap().take().unwrap();
            assert!(uri.starts_with("/api/v1/channel?"), "{uri}");
            for part in ["channel=discord", "account=sales", "managed=true"] {
                assert!(uri.contains(part), "{uri}");
            }
            assert_eq!(token.as_deref(), Some(ADAPTER_TOKEN));
            Self {
                ws,
                got: Vec::new(),
            }
        }

        async fn send(&mut self, frame: serde_json::Value) {
            self.ws
                .send(Message::Text(frame.to_string().into()))
                .await
                .unwrap();
        }

        async fn settings(&mut self, revision: u64, token: Option<&str>) {
            let mut frame = serde_json::json!({
                "kind": "settings", "account_id": "sales", "revision": revision,
                "settings": {}
            });
            if let Some(token) = token {
                frame["secrets"] = serde_json::json!({ "bot_token": token });
            }
            self.send(frame).await;
        }

        /// The next status the adapter sends.
        async fn status(&mut self) -> ChannelStatus {
            loop {
                let message = tokio::time::timeout(Duration::from_secs(10), self.ws.next())
                    .await
                    .expect("a status in time")
                    .expect("the session is open")
                    .unwrap();
                let Message::Text(text) = message else {
                    continue;
                };
                let text = text.as_str().to_string();
                let status = serde_json::from_str::<ChannelFrame>(&text);
                self.got.push(text);
                if let Ok(ChannelFrame::Status(status)) = status {
                    return status;
                }
            }
        }

        async fn expect(&mut self, state: ChannelState, revision: u64) -> ChannelStatus {
            let status = self.status().await;
            assert_eq!(
                (status.state, status.revision),
                (state, Some(revision)),
                "{status:?}"
            );
            assert_eq!(status.account_id, "sales");
            status
        }

        /// Nothing the adapter sent holds any of `secrets`.
        fn holds_none_of(&self, secrets: &[&str]) {
            for text in &self.got {
                for secret in secrets {
                    assert!(!text.contains(secret), "{text}");
                }
            }
        }
    }

    #[tokio::test]
    async fn discord_starts_with_the_settings_and_a_new_token_ends_the_adapter() {
        let path = socket("start");
        let listener = UnixListener::bind(&path).unwrap();
        let mock = Mock::default();
        let gateway = async {
            let mut session = Session::accept(&listener).await;
            session
                .send(serde_json::json!({
                    "kind": "commands", "account_id": "sales", "commands": [], "groups": true
                }))
                .await;
            // Nothing of Discord before the settings.
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(mock.checked.lock().unwrap().is_empty());
            assert!(mock.served.lock().unwrap().is_empty());

            session.settings(3, Some("Bot one-SECRET-token")).await;
            session.expect(ChannelState::Connecting, 3).await;
            session.expect(ChannelState::Connected, 3).await;
            assert_eq!(*mock.served.lock().unwrap(), ["one-SECRET-token"]);
            // The same settings again, as a new session gets them: said again.
            session.settings(3, Some("one-SECRET-token")).await;
            session.expect(ChannelState::Connected, 3).await;
            // Newer, with the same token: kept, with the new revision.
            session.settings(5, Some("one-SECRET-token")).await;
            session.expect(ChannelState::Connected, 5).await;
            // Older ones are not run with.
            session.settings(4, Some("two-SECRET-token")).await;
            session.expect(ChannelState::Connected, 5).await;
            // The same revision with the token withheld, as a session over
            // plain TCP gets it: the token run with is kept.
            session
                .send(serde_json::json!({
                    "kind": "settings", "account_id": "sales", "revision": 5,
                    "withheld": "the connection is neither loopback nor TLS"
                }))
                .await;
            session.expect(ChannelState::Connected, 5).await;
            assert_eq!(mock.served.lock().unwrap().len(), 1);
            // The menu sent before the settings reached the Discord side.
            assert!(matches!(
                mock.frames.lock().unwrap().first(),
                Some(ChannelFrame::Commands(c)) if c.groups
            ));

            // Another token, even with the same revision: the adapter ends,
            // for systemd to start it again.
            session.settings(5, Some("two-SECRET-token")).await;
            session
        };
        let adapter = run(mock.clone(), config(&path));
        tokio::pin!(gateway, adapter);
        let mut session = None;
        let ended = loop {
            tokio::select! {
                ended = &mut adapter => break ended,
                s = &mut gateway, if session.is_none() => session = Some(s),
            }
        };
        let ended = ended.unwrap_err();
        assert!(
            matches!(
                ended.downcast_ref::<Restart>(),
                Some(Restart { revision: 5 })
            ),
            "{ended:#}"
        );
        assert_eq!(mock.served.lock().unwrap().len(), 1);
        assert_eq!(
            *mock.checked.lock().unwrap(),
            ["one-SECRET-token"],
            "the new token is the next run's"
        );
        session
            .unwrap()
            .holds_none_of(&["one-SECRET-token", "two-SECRET-token", ADAPTER_TOKEN]);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn settings_without_a_token_discord_takes_are_said_and_newer_ones_tried() {
        let path = socket("refused");
        let listener = UnixListener::bind(&path).unwrap();
        let mock = Mock {
            refused: vec!["bad-SECRET-token".into()],
            ..Mock::default()
        };
        let gateway = async {
            let mut session = Session::accept(&listener).await;
            session
                .send(serde_json::json!({
                    "kind": "settings", "account_id": "sales", "revision": 1,
                    "withheld": "the connection is neither loopback nor TLS"
                }))
                .await;
            let withheld = session.expect(ChannelState::Failed, 1).await;
            assert!(withheld.error.unwrap().contains("loopback"));
            // The same revision, sent the token this time (a session the
            // gateway sends it over): tried.
            session.settings(1, Some("bad-SECRET-token")).await;
            session.expect(ChannelState::Connecting, 1).await;
            let refused = session.expect(ChannelState::AuthFailed, 1).await;
            assert!(refused.error.unwrap().contains("refused"));
            // Sent again, as to a new session: said again.
            session.settings(1, Some("bad-SECRET-token")).await;
            session.expect(ChannelState::AuthFailed, 1).await;

            session.settings(2, None).await;
            let missing = session.expect(ChannelState::Failed, 2).await;
            assert!(missing.error.unwrap().contains("not set"));
            // Without a token again: said again, not tried.
            session.settings(2, None).await;
            session.expect(ChannelState::Failed, 2).await;

            // The same revision with a token: tried.
            session.settings(2, Some("bad-SECRET-token")).await;
            session.expect(ChannelState::Connecting, 2).await;
            session.expect(ChannelState::AuthFailed, 2).await;

            // An error naming the token says it as [secret].
            session.settings(4, Some("flaky-SECRET-token")).await;
            session.expect(ChannelState::Connecting, 4).await;
            let failed = session.expect(ChannelState::Failed, 4).await;
            assert_eq!(
                failed.error.as_deref(),
                Some("could not reach Discord: Discord did not answer for [secret]")
            );

            session.settings(6, Some("good-SECRET-token")).await;
            session.expect(ChannelState::Connecting, 6).await;
            session.expect(ChannelState::Connected, 6).await;
            session
        };
        let session = tokio::select! {
            ended = run(mock.clone(), config(&path)) => panic!("ended: {ended:?}"),
            session = gateway => session,
        };
        assert_eq!(*mock.served.lock().unwrap(), ["good-SECRET-token"]);
        assert_eq!(
            *mock.checked.lock().unwrap(),
            [
                "bad-SECRET-token",
                "bad-SECRET-token",
                "flaky-SECRET-token",
                "good-SECRET-token"
            ]
        );
        session.holds_none_of(&[
            "bad-SECRET-token",
            "flaky-SECRET-token",
            "good-SECRET-token",
            ADAPTER_TOKEN,
        ]);
        let _ = std::fs::remove_file(&path);
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |name: &str| vars.get(name).cloned()
    }

    fn without<'a>(pairs: &[(&'a str, &'a str)], names: &[&str]) -> Vec<(&'a str, &'a str)> {
        pairs
            .iter()
            .copied()
            .filter(|(k, _)| !names.contains(k))
            .collect()
    }

    #[test]
    fn the_environment_says_where_the_gateway_is() {
        let all = [
            (MANAGED, "1"),
            (CHANNEL, "discord"),
            (ACCOUNT, "sales"),
            (SOCKET, "/run/lanting/channel.sock"),
            (GATEWAY, "ws://127.0.0.1:8080"),
            (TOKEN, ADAPTER_TOKEN),
        ];
        assert!(requested(env(&all)).unwrap());
        assert!(!requested(env(&[])).unwrap());
        for managed in ["1", "true", "TRUE", " True "] {
            assert!(
                requested(env(&[(MANAGED, managed)])).unwrap(),
                "{managed:?}"
            );
        }
        for not in ["", " ", "0", "false", "False"] {
            assert!(!requested(env(&[(MANAGED, not)])).unwrap(), "{not:?}");
        }
        for wrong in ["yes", "2", "on", "no"] {
            assert!(requested(env(&[(MANAGED, wrong)])).is_err(), "{wrong:?}");
        }

        let read = Env::read(env(&all)).unwrap();
        assert_eq!(
            read.address,
            Address::Socket("/run/lanting/channel.sock".into())
        );
        assert_eq!(read.adapter_token, ADAPTER_TOKEN);
        assert!(!format!("{read:?}").contains(ADAPTER_TOKEN));
        // Without the socket, over TCP.
        let tcp = Env::read(env(&without(&all, &[SOCKET]))).unwrap();
        assert_eq!(tcp.address, Address::Url("ws://127.0.0.1:8080".into()));
        for missing in [CHANNEL, ACCOUNT, TOKEN] {
            let error = Env::read(env(&without(&all, &[missing])))
                .unwrap_err()
                .to_string();
            assert!(error.contains(missing), "{error}");
        }
        assert!(Env::read(env(&without(&all, &[SOCKET, GATEWAY]))).is_err());
        let piped: Vec<_> = all
            .iter()
            .map(|&(k, v)| if k == ACCOUNT { (k, "a|b") } else { (k, v) })
            .collect();
        assert!(Env::read(env(&piped)).is_err());
    }

    #[test]
    fn an_error_is_one_line_without_the_secrets() {
        let secrets = vec![ADAPTER_TOKEN.to_string(), "MTIz.bot".to_string()];
        assert_eq!(
            redact(&format!("no\nMTIz.bot or {ADAPTER_TOKEN}"), &secrets),
            "no [secret] or [secret]"
        );
        assert_eq!(redact(&"x".repeat(900), &secrets).len(), ERROR_CHARS);
    }

    #[test]
    fn a_secret_is_taken_out_encoded_too() {
        let secrets = vec!["ab+c/d=e?f&g".to_string()];
        for written in [
            "ab%2Bc%2Fd%3De%3Ff%26g",
            "ab%2bc%2fd%3de%3ff%26g",
            // base64 of the secret, standard and URL-safe, and of
            // `Bot <secret>`, padded and not.
            "YWIrYy9kPWU/ZiZn",
            "YWIrYy9kPWU_ZiZn",
            "Qm90IGFiK2MvZD1lP2YmZw==",
            "Qm90IGFiK2MvZD1lP2YmZw",
        ] {
            assert_eq!(
                redact(&format!("sent {written}."), &secrets),
                "sent [secret]."
            );
        }
        assert_eq!(
            base64("\u{fb}\u{ff}token".as_bytes(), BASE64),
            "w7vDv3Rva2Vu"
        );
        assert_eq!(base64(&[0xfb, 0xff], BASE64_URL), "-_8=");
        assert_eq!(base64(b"a", BASE64), "YQ==");
    }

    #[test]
    fn anything_shaped_like_a_bot_token_is_taken_out() {
        // Made up as the test runs, so that no token is written in the
        // source for secret scanners to find.
        let token = [
            base64(b"1086467355641995264", BASE64_URL),
            "G".repeat(6),
            "x".repeat(38),
        ]
        .map(|part| part.trim_end_matches('=').to_string())
        .join(".");
        assert!(looks_like_bot_token(&token), "{token}");
        assert_eq!(
            redact(&format!("Authorization: Bot {token}. Retried"), &[]),
            "Authorization: Bot [secret]. Retried"
        );
        assert_eq!(redact(&format!("({token})"), &[]), "([secret])");
        assert_eq!(redact(&format!("…{token}…"), &[]), "…[secret]…");
        for kept in [
            "could not reach discord.com: timed out",
            "GET https://discord.com/api/v10/users/@me: 503",
            "error sending request for url (https://cdn.discordapp.com/a.b.c)",
        ] {
            assert_eq!(redact(kept, &[]), kept);
        }
    }
}
