//! Wire types matching `lanting-proto::channel` (spec §3.1) — forked
//! locally so this pack stays independent of the lanting workspace.
//! `cargo build` here works without lanting checked out anywhere.
//!
//! Stay in sync with `crates/lanting-proto/src/channel.rs` in the
//! lanting repo. If lanting extends `ChannelFrame`, this file gains the
//! variant; if lanting changes a field name, this file matches. Pack
//! version pins to the lanting spec version it was built against
//! (currently v0.8 — channel API stabilises here). `Settings` and
//! `Status` are those of lanting issue #519 (managed mode).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChannelFrame {
    Inbound(ChannelInbound),
    Outbound(ChannelOutbound),
    Resume(ChannelResume),
    Ping,
    Pong,
    /// Gateway -> adapter: the chat commands the gateway answers, for
    /// the bot's command menu.
    Commands(ChannelCommands),
    /// Gateway -> adapter, asked for with `writing=true` on the upgrade
    /// (lanting issue #325): a reply as it is being written.
    Writing(ChannelWriting),
    /// Gateway -> adapter, asked for with `managed=true` on the upgrade
    /// (lanting issue #519): the chat app's settings and secrets, right
    /// after `Commands` and again whenever they change.
    Settings(ChannelSettings),
    /// Adapter -> gateway, in managed mode (lanting issue #519): how the
    /// Discord side is doing.
    Status(ChannelStatus),
}

/// The chat app's settings, as the gateway keeps them. Its secrets stay
/// out of logs: [`std::fmt::Debug`] shows only their names.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelSettings {
    pub account_id: String,
    /// Greater in each one sent after, though not by one.
    pub revision: u64,
    /// The fields that are not secret: none for Discord.
    #[serde(default)]
    pub settings: serde_json::Map<String, serde_json::Value>,
    /// The secrets that are set, by field: Discord's is `bot_token`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub secrets: std::collections::BTreeMap<String, String>,
    /// Why the secrets were left out; `None` when they were sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withheld: Option<String>,
}

impl std::fmt::Debug for ChannelSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelSettings")
            .field("account_id", &self.account_id)
            .field("revision", &self.revision)
            .field("settings", &self.settings)
            .field("secrets", &self.secrets.keys().collect::<Vec<_>>())
            .field("withheld", &self.withheld)
            .finish()
    }
}

/// How the Discord side is doing, for the chat app's page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelStatus {
    pub account_id: String,
    pub state: ChannelState,
    /// What went wrong, for `auth_failed` and `failed`. Never a secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The revision of the settings the adapter runs with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelState {
    /// Connecting to Discord, or connecting again.
    Connecting,
    /// Connected: messages come and go.
    Connected,
    /// Discord refused the bot token.
    AuthFailed,
    /// Anything else that keeps it from Discord.
    Failed,
}

/// A reply as it is being written: shown in a message edited as it
/// comes, until an outbound naming the same `reply` takes its place.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelWriting {
    pub account_id: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// Which reply it is.
    pub reply: String,
    /// What the model call in progress wrote so far, or a line saying the
    /// reply is being written.
    pub text: String,
    /// The button that stops the reply.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buttons: Vec<Vec<Button>>,
    /// `text` is only the line saying the reply is being written.
    #[serde(default)]
    pub waiting: bool,
    /// Only says the reply is still being written: nothing to show.
    #[serde(default)]
    pub alive: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelCommands {
    pub account_id: String,
    pub commands: Vec<ChannelCommand>,
    /// The gateway takes group messages (lanting issue #263); until one says
    /// so, they are not passed on, as an older one would take them for
    /// private ones.
    #[serde(default)]
    pub groups: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelCommand {
    /// Without the slash.
    pub name: String,
    pub description: String,
    /// What it takes after its name (lanting issue #294), empty for nothing;
    /// absent from an older gateway, when it may take anything.
    #[serde(default)]
    pub args: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelInbound {
    pub seq: u64,
    pub account_id: String,
    pub channel_message_id: String,
    pub sender_id: String,
    pub content: ChannelMessageContent,
    pub timestamp: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<serde_json::Value>,
    /// Files the message carries, each first sent to the gateway's
    /// `POST /api/v1/channel/files` (lanting issue #106).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<Attachment>,
    /// The group it was sent in (lanting issue #263); none in a private chat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<ChannelGroup>,
}

/// The group a message was sent in (lanting issue #263): on Discord, a
/// server's channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelGroup {
    /// `discord:c<channel id>`: let in by the owner, with its server.
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_name: Option<String>,
    /// To the bot: it names the bot, replies to it, or is a command.
    #[serde(default)]
    pub addressed: bool,
    /// Whether the bot sees every message in the group: it has the Message
    /// Content intent. Otherwise only messages that mention it reach it
    /// with their text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sees_all: Option<bool>,
    /// The server the channel is in (lanting issue #285), which the owner may
    /// let in as a whole: `discord:s<guild id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub space: Option<ChannelPlace>,
    /// The thread the message is in (lanting issue #285), a conversation of
    /// its own, where replies go: `discord:t<thread id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ChannelPlace>,
}

/// A server or a thread of a [`ChannelGroup`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelPlace {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// A file saved in the agent's inbox, as the gateway answered its upload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Attachment {
    pub path: String,
    pub name: String,
    pub media_type: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_path: Option<String>,
    /// An audio file's transcript, when the gateway made one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelOutbound {
    pub seq: u64,
    pub account_id: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    pub content: ChannelMessageContent,
    /// Rows of buttons under the message (lanting issue #203): pressed, the
    /// button's `data` goes back as what the person sent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buttons: Vec<Vec<Button>>,
    /// A question of several answers to show as a poll, in place of the
    /// text (lanting issue #204): a vote goes back as `answer`, a space and
    /// the chosen options' numbers (from 1), comma-separated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll: Option<Poll>,
    /// A part of a reply with more to come (lanting issue #212): the agent
    /// is still working.
    #[serde(default)]
    pub partial: bool,
    /// The reply being written this is a part of (with `partial`) or the
    /// end of (lanting issue #325): it takes the place of what was shown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<String>,
}

/// A question of several answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Poll {
    pub question: String,
    pub options: Vec<String>,
    pub answer: String,
}

/// A button under a message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Button {
    pub label: String,
    pub data: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelResume {
    pub account_id: String,
    pub since_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChannelMessageContent {
    Text {
        text: String,
    },
    Image {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caption: Option<String>,
    },
    /// Outbound, a file an agent sent: `url` is the gateway's
    /// `/api/v1/channel/files/<agent>/<file>`, fetched with the adapter
    /// token.
    File {
        url: String,
        filename: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caption: Option<String>,
    },
    Audio {
        transcript: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_seconds: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
    Location {
        latitude: f64,
        longitude: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        accuracy_meters: Option<f32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        address: Option<String>,
    },
    Contact {
        display_name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phone_number: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        vcard: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_read_as_the_gateway_writes_them_and_keep_their_secret_out_of_debug() {
        let frame: ChannelFrame = serde_json::from_str(
            r#"{"kind":"settings","account_id":"sales","revision":7,"settings":{},
                "secrets":{"bot_token":"MTIz.s3cr3t"}}"#,
        )
        .expect("settings");
        let ChannelFrame::Settings(settings) = &frame else {
            panic!("settings");
        };
        assert_eq!(settings.revision, 7);
        assert_eq!(settings.secrets["bot_token"], "MTIz.s3cr3t");
        let shown = format!("{frame:?}");
        assert!(
            !shown.contains("s3cr3t") && shown.contains("bot_token"),
            "{shown}"
        );

        let withheld: ChannelFrame = serde_json::from_str(
            r#"{"kind":"settings","account_id":"sales","revision":8,
                "withheld":"the connection is neither loopback nor TLS"}"#,
        )
        .expect("withheld");
        let ChannelFrame::Settings(withheld) = withheld else {
            panic!("settings");
        };
        assert!(withheld.secrets.is_empty() && withheld.withheld.is_some());
    }

    #[test]
    fn a_status_is_written_as_the_gateway_reads_it() {
        let frame = ChannelFrame::Status(ChannelStatus {
            account_id: "sales".into(),
            state: ChannelState::AuthFailed,
            error: Some("Discord refused the bot token".into()),
            revision: Some(7),
        });
        assert_eq!(
            serde_json::to_string(&frame).expect("json"),
            r#"{"kind":"status","account_id":"sales","state":"auth_failed","error":"Discord refused the bot token","revision":7}"#
        );
        let connected = ChannelFrame::Status(ChannelStatus {
            account_id: "sales".into(),
            state: ChannelState::Connected,
            error: None,
            revision: Some(7),
        });
        assert_eq!(
            serde_json::to_string(&connected).expect("json"),
            r#"{"kind":"status","account_id":"sales","state":"connected","revision":7}"#
        );
    }
}
