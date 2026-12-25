# lanting-channel-discord

Lanting was called Havn up to its release 0.3.8, and this repository was `havn-channel-discord`. This release works with Lanting 0.4.0 and later; the gateway versions this README names before 0.4.0 are Havn's.

A daemon that connects a Discord bot to a [Lanting](https://github.com/amplimit/lanting) gateway: people message the bot in Discord, privately or in a server's channels, and the Lanting agent bound to it answers there.

It runs as its own process, apart from the gateway, and talks to it over the gateway's channel protocol (a WebSocket at `/api/v1/channel`). It holds the bot token and an adapter token; it cannot read the gateway's credentials or reach the agents. Stopping it stops the bot and nothing else.

## What it does

- **Private messages** with the bot, both ways.
- **Server channels.** A message that mentions the bot (or a role that is the bot's), or replies to one of its messages, opens a **thread** from it, named from its first line. The thread is a conversation of its own: every message in it is to the bot, with no mention needed, and the reply goes there. The thread is opened when the first reply goes, so a channel that is not let in keeps no empty thread. In a thread someone else opened, a mention or a reply is needed, and that thread is a conversation of its own too.
- **Letting a server in.** The gateway answers only channels it has let in: the owner is told of a channel turned away, with **Allow the whole server** and **Allow this channel** (see [Group chats](https://github.com/amplimit/lanting#group-chats) in the Lanting README).
- **Slash commands.** The gateway's commands (`/new`, `/stop`, `/model`, ...) are the bot's slash commands, and one that takes something after its name has an optional `text` for it. A command shows in the chat as it was asked, and goes to the gateway as if typed.
- **Buttons** the gateway puts under a message (such as **Approve** and **Deny**) are shown under it. A press goes to the gateway as the button's command from the person who pressed it, and the buttons come off, so it is pressed once.
- **Questions of several answers** (the agent's `ask_choice`) are a menu that takes several choices; a choice goes back as the person's answer and the menu comes off. A menu carries its answer, so it outlives a restart; one whose answer does not fit Discord's 100 characters is remembered while the daemon runs (the last 1024).
- **Files both ways.** Files someone attaches to a message to the bot go to the gateway (up to 25 MB each), which saves them in the agent's inbox and reads the text of PDFs, Word documents and spreadsheets; a voice message goes as `voice.ogg`, which the gateway transcribes when `[transcription]` is set. A file the agent sends is posted with its caption (up to 10 MB, Discord's limit for a server without boosts); one that cannot be sent is named in a message instead.
- **Replies and mentions.** A message that replies to another starts with a line saying what it answers (the bot's message, the person's own, or someone else's), its text cut to 500 characters, quoted and marked as user-supplied. Mentions, channels and custom emoji are written as their names (`@ann`, `#general`, `:wave:`).
- **Replies as they are written**, from a gateway of 0.2.15 or later. When the agent starts a reply, the daemon sends one message, "Replying…", with a **Stop** button under it, where the reply goes (a thread waiting for its first reply is opened then), and edits it as the model writes, at most every 1.5 seconds (Discord allows a bot about five edits in five seconds in a channel); a reply longer than one message goes on in the next, and the button moves to the last. The text the model writes before it uses a tool stays as a message of its own, keeping the button while the tool runs, and the reply goes on in a message below it. The finished reply takes the place of what was shown, and the button goes; if it cannot be put there (the message was deleted, the thread archived), what is not shown is sent in new messages (and then what was shown goes). A reply to a mention opens its thread only when it has text: until then the typing indicator shows in the channel, so a reply that says nothing opens no thread. **Stop** does what `/stop` does, for the same people, and the text written so far stays, followed by `(stopped)`; it stops the reply's own conversation, also when its thread could not be opened and the reply went to the channel. The button stays until the reply ends, as the gateway decides who may stop it; a person's presses within 5 seconds count once. One pressed after its reply ended stops nothing and is taken off. While the agent thinks, runs a tool or waits for an approval, the gateway says every minute that the reply is still being written; a reply that hears nothing for 3 minutes (the agent or the gateway went away) keeps what it showed and loses its button, and a message that only said "Replying…" goes. `/stop` still works then. `/stop` works as before. With an older gateway, replies come once written, as before.
- **Formatted replies.** Discord shows the agent's Markdown as it is written. A long reply is split under Discord's 2000 characters at paragraph, line or word breaks; a code block cut in two is closed and opened again.
- **No pings.** Nothing the bot sends mentions anyone: an `@everyone` the agent writes is text.
- **A typing indicator** in private chats, from a message until its reply (in a server a message may get no reply, so none shows there).
- **Replies missed while disconnected.** When the daemon reconnects to the gateway, it gets the replies sent meanwhile that the gateway kept (the last 5 minutes), in order, before any new one. It keeps the last reply it delivered in `<account_id>.state.json` in the unit's `StateDirectory` (or next to the config file, or at `--state`), so a restart resumes too. Each conversation's replies are delivered in order, by a worker of its own (which alone opens its thread), so one Discord rate-limits holds up no other; a restart resumes from the earliest reply not delivered yet, and does not deliver again those after it that were.

Who may use the bot, what the commands do and how chats work is decided by the gateway: see [Channel Adapters](https://github.com/amplimit/lanting#channel-adapters), [Chat commands](https://github.com/amplimit/lanting#chat-commands) and [Invite codes](https://github.com/amplimit/lanting#invite-codes) in the Lanting README.

## Requirements

- A Lanting gateway, 0.4.0 or later (`lanting --version`).
- A Discord application with a bot (below).
- Linux on x86_64 or aarch64 for the release binaries; elsewhere, Rust 1.94 or later to build the daemon.

## Setup

### 1. Make the Discord bot

In the [Developer Portal](https://discord.com/developers/applications), **New Application**, then:

1. **Bot**: **Reset Token** and keep the token. Under **Privileged Gateway Intents**, turn on **Message Content Intent**: without it the bot reads only messages that mention it, so in a thread each message needs a mention. The daemon reads the setting when it starts, and says in its log when it is off.
2. **Installation**: for **Guild Install**, the scopes `bot` and `applications.commands`, and the permissions **View Channels**, **Send Messages**, **Send Messages in Threads**, **Create Public Threads**, **Read Message History** and **Attach Files**. Open the install link to add the bot to a server.

### 2. Declare the bot's account in the gateway

In the gateway's `config.toml`, add the account and bind it to an agent:

```toml
[[channels.discord.accounts]]
id                = "acme-discord"
adapter_token_ref = "secret:channel:discord:acme-discord"
dm_policy         = "allowlist"   # or "open": anyone who finds the bot
group_policy      = "allowlist"   # servers: "off" (the default), "allowlist" or "open"

[[bindings]]
agent_id   = "<id of the agent that answers, from `lanting agent list`>"
channel    = "discord"
account_id = "acme-discord"
```

A person is `discord:` and their user id (with Developer Mode on in Discord's settings, **Copy User ID**); a server is `discord:s<id>` and a channel `discord:c<id>`, for `allow_from` and `allow_groups`. Changes to `[[channels]]` and `[[bindings]]` apply when the gateway restarts.

### 3. Give the gateway and the daemon a shared adapter token

```bash
ADAPTER_TOKEN="$(openssl rand -base64 32 | tr -d '\n')"
lanting credential add channel:discord "$ADAPTER_TOKEN" --name acme-discord
```

### 4. Install the daemon

```bash
VERSION=0.3.0
asset="lanting-channel-discord-$(uname -m)-unknown-linux-musl.tar.gz"
base="https://github.com/amplimit/lanting-channel-discord/releases/download/v$VERSION"
curl -fL -O "$base/$asset" -O "$base/$asset.sha256"
sha256sum -c "$asset.sha256"
tar -xzf "$asset"
sudo install -m 755 lanting-channel-discord /usr/local/bin/
```

Or build it from source: `cargo build --release --locked`, then install `target/release/lanting-channel-discord`.

### 5. Configure the daemon

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin lanting-dc
sudo install -d -m 755 /etc/lanting-channel-discord
sudo install -m 600 -o lanting-dc -g lanting-dc config.example.toml /etc/lanting-channel-discord/config.toml
sudoedit /etc/lanting-channel-discord/config.toml
```

```toml
bot_token     = "MTIz..."                   # from the Developer Portal
lanting_gateway  = "ws://127.0.0.1:8080"       # the gateway's `listen` address; wss:// behind TLS
adapter_token = "<the ADAPTER_TOKEN above>"
channel_id    = "discord"                   # as in [[channels.discord.accounts]]
account_id    = "acme-discord"              # the account's id
```

### 6. Run it under systemd

```ini
# /etc/systemd/system/lanting-channel-discord.service
[Unit]
Description=Lanting channel adapter for Discord
After=network.target lanting.service
Wants=lanting.service

[Service]
ExecStart=/usr/local/bin/lanting-channel-discord --config /etc/lanting-channel-discord/config.toml
Restart=always
RestartSec=5
User=lanting-dc
StateDirectory=lanting-channel-discord
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now lanting-channel-discord
sudo journalctl -u lanting-channel-discord -f
```

### 7. Let people in, and connect your own account

With `dm_policy = "allowlist"`, only people in `allow_from` and those admitted with an invite code may write to the bot privately (`lanting invite create --channel discord --account acme-discord`; they send the bot `/start <code>`). To be answered as yourself, the agent's owner, connect your Discord account: on the agent's settings page, **chat apps** > **connect**, then send the bot `/start <code>` privately.

A server is let in by its `group_policy`: with `allowlist`, the first mention in a channel tells you, in your connected chat, with **Allow the whole server** and **Allow this channel**; the agent's settings page and `allow_groups` let them in too. Letting a server in lets in all of it, channels made later included, for everyone in it; Discord's channel permissions decide where the bot can read and write.

## Managed by the gateway

With a gateway that keeps chat apps itself (Lanting issue [#519](https://github.com/amplimit/lanting/issues/519)), none of the setup above is done by hand: the operator adds a Discord chat app on the dashboard's chat apps page, with the bot token (step 1), who may use it and the agent it answers as, and the gateway runs the daemon for it. The daemon is installed once, by root, with `sudo lanting channel install discord`, which installs this binary as `/usr/local/bin/lanting-channel-discord` and the template unit `lanting-channel-discord@.service`; the gateway then runs one instance of it for each Discord chat app, `lanting-channel-discord@<id>.service`, as a user of its own (see [Adapters the gateway runs](https://github.com/amplimit/lanting/blob/main/docs/en/channels.md#adapters-the-gateway-runs)).

- **Managed mode.** The daemon runs managed when it is started without `--config` (and without `LANTING_DC_CONFIG`) and with `LANTING_MANAGED=1` (or `true`; `0`, `false` or empty is as if it were not set, and any other value stops it at start). It then reads no config file: it takes its channel, account and adapter token from `LANTING_CHANNEL_ID`, `LANTING_ACCOUNT_ID` and `LANTING_ADAPTER_TOKEN`, which the gateway writes to the instance's environment file, and connects to the gateway's Unix socket, `LANTING_GATEWAY_SOCKET`, asking for the chat app's settings (`managed=true`). Its files go to the gateway over the socket too. With `--config`, it runs from the file as above, whatever the environment says.
- **The bot token** comes from the gateway, over the socket, right after the connection opens. The daemon connects to Discord only once it has it: until then, and while the gateway withholds it or none is set, it waits and says why. The token is never written to a file or the log, and never sent back.
- **What it tells the gateway**, shown on the chat app's page: `connecting`, `connected`, `auth_failed` (Discord refused the bot token) or `failed` (anything else: no token set, Discord not reachable), with what went wrong and the revision of the settings it runs with. No error it sends holds the bot token or the adapter token, as they are, percent-encoded or in base64, nor anything shaped like a Discord bot token.
- **When the settings change.** Until the daemon is connected to Discord (no token yet, a token Discord refused, Discord not reachable), new settings are tried at once. Once it is connected, new settings with the same bot token change nothing; a new bot token (also with the same revision, as when the token was withheld from an earlier connection) ends the daemon with exit code 75, and systemd starts it again (`Restart=always`, within 5 seconds), when the gateway sends it the new token as it connects. Replies sent meanwhile are delivered once it is back, as after any restart.
- **State.** The last reply delivered is kept in the instance's `STATE_DIRECTORY` (`/var/lib/lanting-channel-discord/<id>`), which systemd sets.
- **Logs.** `journalctl -u 'lanting-channel-discord@<id>.service'` (with the id as `systemd-escape` writes it: the chat app's page gives the command).
- **Run by hand.** Where the gateway runs no adapter (it does not run as root, or not as the unit `lanting`), run the daemon yourself in managed mode, with `LANTING_GATEWAY` (the gateway's `ws://` or `wss://` URL) in place of `LANTING_GATEWAY_SOCKET`, and the adapter token from `POST /settings/chat-apps/discord/<id>/token?show_token=true` of the gateway's API. The gateway sends the bot token over TCP only from this host's loopback, or through a proxy that terminates TLS: see [Managed adapters](https://github.com/amplimit/lanting/blob/main/docs/en/channels.md#managed-adapters).

`lanting-channel-discord --capabilities` prints `{"managed":1}`: `lanting channel install` reads it to tell a release that runs managed from an older one. Each release archive is signed with minisign (`<archive>.minisig`), which `lanting channel install` checks; a tagged release that cannot be signed is not published.

## Check that it works

The log shows the bot and the connection to the gateway:

```
INFO lanting_channel_discord: discord bot identified bot=acme sees_all=true
INFO lanting_channel_discord::lanting_ws: lanting WS connected
INFO lanting_channel_discord: discord slash commands set commands=16
```

Then message the bot privately; the bound agent answers, and typing `/` shows its commands (Discord may take a minute to show new ones).

## Limitations

- A mention in a voice or stage channel's chat, where Discord opens no thread, is answered in that chat; so is one where the bot may not open threads (it lacks **Create Public Threads** or **Send Messages in Threads**). A slash command in a channel is answered in the channel, not a thread.
- A forwarded message is not passed on.
- Server messages go on only once the gateway has said, when the daemon connects, that it takes them; until then (the first moment after a start) they are dropped.
- An edited message, a reaction and an embed are not passed on.
- Stickers are passed on as their names, not their pictures.
- A thread named before a restart and not opened yet is opened with the name "conversation".
- One shard: enough for a bot in up to 2,500 servers.

## License

Apache-2.0
