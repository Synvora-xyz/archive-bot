# Synvora archive bot

Synvora works like a mailbox, not an archive. It keeps the files sent in a
server's channels for a while (90 days by default), and members' devices keep
the files they opened. People who join later can't open files whose server
copy is gone.

If your server wants its files for longer, run this bot on a machine of your
own, such as a small VPS or a home server:

- it saves every file of the channels it can read, as soon as it is sent;
- when the server copy has expired and a member taps **Recover from archive**,
  the bot sends that one file back to Synvora, which keeps it for a few more
  days (7 by default);
- you decide what is kept, for how long and how much space it may use.

Synvora checks every file the bot sends back against the SHA-256 hash of the
original upload. A bot can only return the exact original file: it can't
replace it or slip in anything else.

## What the bot can and can't see

- **Normal channels:** the bot stores the files as they were sent.
- **Encrypted (E2EE) channels:** the bot stores the encrypted bytes. The key
  is in the message, which the bot can't read, so the files on your disk
  stay unreadable to you and to anyone who gets into the machine. Members who
  can read the message decrypt the recovered file on their own device.
- **Direct messages and group chats:** not archived, because bots aren't in
  them.
- **Deleted messages:** their files are deleted from the archive too.
- **Permissions:** the bot sees what its roles allow, like any member. It
  only archives channels where it has **View Channel** and **Read Message
  History**.

The bot only connects out to your Synvora instance and listens on no port. It
sends its token only to that instance.

## Setup

### 1. Create the bot in Synvora

1. Open **Settings → Developers** and click **Create Application** (for
   example, name it "Archive").
2. Click **Issue New Token** and copy the token. It starts with `Bot.` and is
   shown only once.
3. Click **Invite to server** and choose your server. You need the Manage
   Bots permission there.
4. In the server settings, give the bot a role that can **View Channel** and
   **Read Message History** in the channels you want to keep. Usually the
   default role already can.

### 2. Run it with Docker (recommended)

```sh
mkdir synvora-archive && cd synvora-archive
curl -fsSLO https://raw.githubusercontent.com/synvora-xyz/archive-bot/main/docker-compose.yml
curl -fsSL https://raw.githubusercontent.com/synvora-xyz/archive-bot/main/.env.example -o .env
nano .env        # paste the token into SYNVORA_BOT_TOKEN
docker compose up -d
docker compose logs -f
```

The first start downloads every file still on the server, then the bot keeps
up as new files arrive. The files live in the `archive-data` Docker volume.

To update:

```sh
docker compose pull && docker compose up -d
```

### Or run the binary

Download it from
[Releases](https://github.com/synvora-xyz/archive-bot/releases): static Linux
builds for x86_64 and arm64. You can also build it with `cargo build --release`
(Rust 1.80 or later).

```sh
export SYNVORA_BOT_TOKEN=Bot.…
export ARCHIVE_DIR=/var/lib/synvora-archive
./synvora-archive-bot
```

To run it as a service, use a systemd unit with `Restart=always`.

## Settings

All settings are environment variables. See `.env.example` for a
ready-to-edit file.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SYNVORA_BOT_TOKEN` | (required) | The bot token (`Bot.…`). |
| `SYNVORA_URL` | `https://synvora.xyz` | Your Synvora instance. |
| `SYNVORA_WS_URL` | `wss://<host>/ws/v1` | The realtime gateway, if it has another address. |
| `ARCHIVE_DIR` | `./archive` (`/data` in Docker) | Where files are kept. |
| `ARCHIVE_MAX_GB` | `0` (no limit) | Above this size, the oldest files are deleted first. |
| `ARCHIVE_MAX_FILE_MB` | `0` (no limit) | Skip files bigger than this. |
| `ARCHIVE_SERVERS` | (all) | Only these servers (comma-separated ids). |
| `ARCHIVE_SCAN_MINUTES` | `360` | How often every channel is listed again, to catch files missed while offline. |
| `ARCHIVE_PARALLEL` | `4` | Files downloaded or sent back at once. |
| `RUST_LOG` | `info` | Log level. |

## How it works

1. **Saving files.** The bot connects to the realtime gateway and downloads
   each file as it is sent. On start and every few hours, it also lists every
   channel's files (`GET /channels/:id/attachments`) to catch anything it
   missed while offline.
2. **Registering them.** The bot tells Synvora which files it holds
   (`POST /archive/copies`, with each file's SHA-256). Synvora keeps a copy
   only when its hash matches the original upload. Members then see that the
   file is in the server archive.
3. **Recovering a file.** When a member asks for an expired file, Synvora
   sends `ARCHIVE_RESTORE_REQUEST` to the bots holding it. The bot also polls
   `GET /archive/requests` every minute, in case it was offline. It checks
   its copy and uploads it (`PUT /archive/attachments/:id/content`). Synvora
   checks the hash, stores the file for a few days and updates the message.

On disk, each file is stored under `files/<last two digits>/<attachment id>`,
next to a small `.json` file that describes it. To back up the archive, copy
the folder. If you delete files by hand, restart the bot so it notices.

## FAQ

**How much space does it need?** About as much as all the files ever sent in
your channels. Set `ARCHIVE_MAX_GB` to cap it.

**What if the bot is offline?** Recovery waits until it comes back: requests
stay open for 30 minutes, and the member can ask again. Files sent while it
was offline are saved at the next scan, as long as they are still on the
server.

**Can two bots archive the same server?** Yes. Synvora asks all of them; the
first one to start sending the file gets it, and the others skip it.

**Is a recovered file the same file?** Yes, byte for byte, or Synvora refuses
it.

## License

Apache-2.0. See [LICENSE](LICENSE).

This repository is published from the Synvora monorepo. Please report issues
here.
