# Cadence

Cadence is a self-hosted Discord music bot written in Go. It is being
built to provide reliable music playback and a shared music experience
across Discord servers and voice channels, while remaining straightforward
to run and operate yourself.

The goal is a capable, maintainable music bot that can grow over time
without becoming tied to a hosted service or a single Discord server.

## What Cadence Is

Cadence is intended to run as one application that can manage multiple
Discord bot identities and multiple independent playback sessions.

A single bot identity can participate in one voice channel per Discord
server, while the same identity can serve different servers concurrently.
When more than one music session is needed in the same server, Cadence
will be able to manage additional bot identities within that same running
application.

Each voice-channel session will have its own queue and playback state.
People in a voice channel will be able to share that session rather than
having to manage separate personal players.

Cadence is designed as a self-hosted application for people who want to
run and manage their own bot. It is not intended to be a hosted music-bot
service.

## Project Goals

The main goals for Cadence are:

- **Reliable playback:** dependable voice connections, audio delivery,
  and recovery from interruptions.
- **Multiple sessions:** independent playback in multiple voice channels
  and Discord servers from one running Cadence instance.
- **Multiple bot identities:** support multiple Discord bot accounts
  when multiple simultaneous sessions are needed within one server.
- **Shared music experience:** queues, playlists, playback controls, and
  related features that work naturally for everyone in a voice channel.
- **Persistence:** retain playlists and important queue state across
  restarts, with backup and recovery capabilities.
- **Operational visibility:** useful logs, health information, and
  metrics to make the application understandable and maintainable.
- **Straightforward self-hosting:** support practical deployment as a
  standalone application or in a container.
- **Room to grow:** keep application logic separated from Discord,
  audio providers, and storage so that the project can evolve without
  becoming difficult to maintain.

## Roadmap

### Version 1.x

The first major release is focused on delivering a solid, usable music
bot with YouTube as its initial music provider.

The planned 1.x foundation includes:

- Discord bot connectivity and voice playback.
- Multiple Discord servers and independent voice-channel sessions.
- Management of multiple bot identities in one Cadence process.
- Queue and playlist management.
- Playback controls and sensible session recovery.
- Persistent application data and backup/restore support.
- Prefix commands and Discord slash commands.
- Useful playback information and music-related interactive features.
- Configuration, logging, metrics, and operational health reporting.

The emphasis for 1.x is a dependable end-to-end application, not simply
a collection of provider integrations.

### Version 2.x and Beyond

Additional music providers are planned for a later release. Potential
integrations include Plex and other services such as Pandora and Spotify.
Their inclusion will depend on provider capabilities, API availability,
and applicable terms of service.

The architecture will leave room for these integrations, but the initial
release will concentrate on getting YouTube playback and the overall
session experience right.

Other ideas may be explored as the project develops. The roadmap is
directional; details and priorities may change as implementation and
testing provide better information.

## Design Approach

Cadence is being developed as a modular monolith: one application and
one deployment, with clear internal boundaries.

The intent is to keep core application behavior independent of specific
Discord, audio-provider, and persistence implementations wherever
practical. This should make the system easier to test, operate, and
extend while avoiding the overhead of splitting the application into
separate services prematurely.

Reliability and maintainability take priority over adding features
quickly. Changes are expected to be developed and tested deliberately,
with particular attention to concurrency, voice-session lifecycle,
recovery, and data integrity.

## Project Status

Cadence is under active development. It is not yet a stable, general-use
release, and the roadmap describes intended capabilities rather than a
promise that every feature is currently available.

### Implemented in 6.0.0 Foundation

- `cmd/cadence`: Application entrypoint with signal-aware bounded shutdown.
- `internal/config`: Typed YAML (`configs/cadence.example.yaml`), `CADENCE_*`
  environment overrides, non-secret CLI flags, validation, and `Secret` redaction.
- `internal/observe`: Redacting `slog` logging, isolated Prometheus `/metrics`,
  and `/healthz` / `/readyz` HTTP endpoints.

Build and verify without CGO:

```sh
CGO_ENABLED=0 go build ./cmd/cadence
make check
```

### Pre-Commit & Security Automation

Cadence provides a manual-first Python `pre-commit` environment (`.venv/`, `.pre-commit-cache/`) and isolated Go security tooling (`.tools/go-bin/`). No Git hooks are installed automatically, and all checks are non-mutating:

```sh
make help             # List all available targets
make precommit-setup  # Create .venv/ and install pinned Python dependencies (requires network on first run)
make precommit        # Run manual non-mutating pre-commit checks across all files
make security         # Run precommit + golangci-lint + gosec + test/race/cross + govulncheck (network for vuln DB)
make security-clean   # Remove generated .venv/, .pre-commit-cache/, and .tools/ directories
```

## Commands

Prefix commands require **Message Content Intent**; equivalent slash commands are registered globally on startup.

- **Playback:** `!play <local-file>` (`/play`), `!np` / `!nowplaying` (`/nowplaying`), `!queue` (`/queue`), `!skip` (`/skip`), `!pause` (`/pause`), `!resume` (`/resume`), `!clear` (`/clear`), `!stop` (`/stop`)
- **Voice:** `!join`, `!leave` (`/leave`) — Cadence also automatically stops playback, clears the queue, and leaves after `CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD` (default `30s`, `0s` disables) when no human users remain in its voice channel.
- **General:** `!help [topic]` (`/help`), `!version`, `!settings [show|empty-channel-grace <duration|default>]` (`/settings`) — any server member can view settings; updating `empty-channel-grace` requires the **Manage Server** permission (persisted per server when storage is enabled, with `0s` disabling auto-leave and `default` reverting to the global setting).

### Storage Maintenance CLI Commands

When persistent storage is configured (`storage.data_dir` or `storage.db_path`), Cadence provides offline/maintenance CLI subcommands:

```sh
# Create a verified SQLite backup in storage.backup_dir and apply storage.backup_retention
cadence backup [-config /path/to/cadence.yaml]

# Offline crash-safe restore from a verified backup file (stop Cadence before running)
cadence restore -backup /path/to/cadence-YYYYMMDDTHHMMSSZ.db [-config /path/to/cadence.yaml]
```

## Docker Deployment

Cadence provides a multi-stage `Dockerfile` (`linux/amd64` and `linux/arm64`), `.dockerignore`, and a minimal `compose.yaml` for self-hosting with FFmpeg included and `CGO_ENABLED=0` preserved.

### Prerequisites

- Docker Engine 24+ with BuildKit enabled (`linux/amd64` or `linux/arm64`) and Docker Compose v2 (`docker compose`).
- A Discord bot application with **Message Content Intent** enabled in the Discord Developer Portal (required for `!play` and `!stop` prefix commands).

### Setup

1. Copy `env.sample` to `.env` (`.env` is ignored by Git and `.dockerignore`) and edit `.env` to supply your own Discord bot token and host media directory before starting Compose:

   ```sh
   cp env.sample .env
   ```

   At minimum, set `CADENCE_DISCORD_TOKEN` and `CADENCE_HOST_MEDIA_DIR` in `.env`.

2. Ensure the host media directory and files are readable and traversable by container UID/GID `10001` (for example, `chmod -R a+rX /path/to/your/media` or `chown -R 10001:10001 /path/to/your/media`). The media directory is mounted read-only at `/media:ro` and may point to a read-only NAS mount. Media files are external runtime data (ignored by Git and `.dockerignore`) and are not included in the container image.

3. Create the persistent host data directory and assign ownership to UID/GID `10001` before first startup:

   ```sh
   mkdir -p ./data
   chown -R 10001:10001 ./data
   ```

   Compose enables persistent SQLite storage by default (`CADENCE_STORAGE_DATA_DIR=/data`, `CADENCE_STORAGE_BACKUP_DIR=/data/backups`), so per-server `GuildSettings` (`!settings` / `/settings`) and `cadence backup` / `cadence restore` are active out of the box. Under `/data`, Cadence stores `cadence.db`, WAL sidecars (`cadence.db-wal`, `cadence.db-shm`), `cadence.db.lock`, and verified backups in `/data/backups/`. If `/data` is missing or unwritable by `10001:10001`, Cadence fails fast at startup rather than falling back to ephemeral storage. Because SQLite WAL mode and `flock` require a local POSIX filesystem, place `CADENCE_HOST_DATA_DIR` (and any custom `CADENCE_STORAGE_DATA_DIR` or `CADENCE_STORAGE_BACKUP_DIR` overrides) on persistent local storage rather than an NFS/SMB NAS share.

### Build, Run, Logs, and Shutdown

When `VERSION` is not set, Compose passes `VERSION=dev` to the `Dockerfile` build argument. Set `VERSION` explicitly when building a release so the embedded version is reported by `!version`:

```sh
# Build and start in the background (defaults to VERSION=dev)
docker compose up -d --build

# Build and start with an explicit version embedded for !version
VERSION=v0.1.0 docker compose up -d --build

# Follow structured logs
docker compose logs -f cadence

# Graceful shutdown (sends SIGTERM; stop_grace_period is 15s)
docker compose down
```

### Health and Readiness Endpoints

Observability endpoints listen on `127.0.0.1:9090` inside the container and are not published publicly by default:

- `/healthz`: Process liveness (used by the Compose `healthcheck`; returns `200 OK` while the HTTP server is alive).
- `/readyz`: Application readiness (returns `200 OK` when Discord gateways are ready and enabled SQLite storage passes its health check, and `503 Service Unavailable` during startup, reconnects, storage unavailability, or shutdown).

The repository will document implementation status, development
practices, architecture, and future plans as those materials are
established.

## License

Cadence is licensed under the GNU General Public License, version 3 or
(at your option) any later version. See [LICENSE](LICENSE) for the
complete license text.
