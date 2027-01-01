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

- **Playback & Discovery:** `!search [--track|-t | --album|-a | --artist|-r] <query>` (`/search`), `!play [--track|-t | --album|-a | --artist|-r] <query|local-file|youtube-url>` (`/play query:<...> [mode:auto|track|album|artist]`), `!np` / `!nowplaying` (`/nowplaying`), `!queue` (`/queue`), `!skip` (`/skip`), `!pause` (`/pause`), `!resume` (`/resume`), `!clear` (`/clear`), `!stop` (`/stop`) — `!search` / `/search` is for discovery without joining voice or modifying the queue; `!play` / `/play` is for playback: default and `--track` (`-t`) play a matching local track, exact relative file path (`file:<path>`), or single `https://` YouTube video, playlist, or seeded Radio/Mix (`watch?v=...&list=RD...`) URL (streaming via `yt-dlp` + `ffmpeg` without downloading full files; Radio/Mix results are dynamic, deduplicated in first-seen order, and may be partial or bounded; seedless `RD...` URLs and live streams are not supported), `--album` (`-a`) queues a local album in disc/track order, and `--artist` (`-r`) queues an artist's owned local catalogue (up to 8,000 pending tracks).
  - *YouTube Runtime & Third-Party Notices:* Container images bundle pinned `yt-dlp` (`2026.12.12`, The Unlicense, including bundled `yt-dlp-ejs` / PyInstaller components) and `deno` (`v2.9.10`, MIT) with SHA-256 verification; configure `CADENCE_MEDIA_YTDLP_PATH` (or `media.ytdlp_path`) for custom `yt-dlp` paths and `CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT` (or `media.youtube_track_open_timeout`, default `25s`) for YouTube track-open budgets.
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

1. Copy `env.sample` to `.env` (`.env` is ignored by Git and `.dockerignore`) and configure your Discord credentials and runtime settings:

   ```sh
   cp env.sample .env
   ```

   Edit `.env` to set your Discord bot token(s) (`CADENCE_DISCORD_IDENTITIES_*` for multi-identity or `CADENCE_DISCORD_TOKEN` for single-bot), `CADENCE_UID`/`CADENCE_GID` (numeric UID/GID, defaulting to `10001:10001`), and volume names (`CADENCE_MEDIA_VOLUME`, `CADENCE_DATA_VOLUME`). Cadence always runs as a non-root numeric `UID:GID` via Compose `user:` without a root entrypoint.

2. Provision the external read-only media volume (`cadence_media` by default) before starting Compose, or use the local development override (`compose.override.example.yaml`) if mounting `./media` directly. See [External NFS Media Volume](#external-nfs-media-volume) and [Local Development Override](#local-development-override).

3. Persistent `/data` volume ownership is initialized automatically on startup by the one-shot `cadence-init` service to match `CADENCE_UID:CADENCE_GID` before `cadence` starts as that non-root identity.

### Build, Run, Logs, and Shutdown

When `VERSION` is not set, Compose passes `VERSION=dev` to the `Dockerfile` build argument. Set `VERSION` explicitly when building a release so the embedded version is reported by `!version`:

```sh
# Build and start in the background (defaults to VERSION=dev)
docker compose up -d --build

# Build and start with an explicit version embedded for !version
VERSION=v0.1.0 docker compose up -d --build

# Check container status and follow structured logs
docker compose ps
docker compose logs -f cadence

# Graceful shutdown (sends SIGTERM; stop_grace_period is 15s; preserves named volumes)
docker compose down
```

### Health and Readiness Endpoints

Observability endpoints listen on `127.0.0.1:9090` inside the container and are not published publicly by default:

- `/healthz`: Process liveness (used by the Compose `healthcheck`; returns `200 OK` while the HTTP server is alive).
- `/readyz`: Application readiness (returns `200 OK` when Discord gateways are ready and enabled SQLite storage passes its health check, and `503 Service Unavailable` during startup, reconnects, storage unavailability, or shutdown).

Verify both inside the running container:

```sh
docker compose exec cadence wget -qO- http://127.0.0.1:9090/healthz
docker compose exec cadence wget -qO- http://127.0.0.1:9090/readyz
```

### External NFS Media Volume

`compose.yaml` mounts `${CADENCE_MEDIA_VOLUME:-cadence_media}` read-only at `/media` (`cadence_media:/media:ro`) and declares it `external: true`. The volume is managed independently of the Cadence Compose project and **must exist before running `docker compose up`** (Compose does not create it or silently fall back to `./media`).

Example provisioning an NFSv4 read-only volume with Docker's local driver:

```sh
docker volume create \
  --driver local \
  --opt type=nfs \
  --opt "o=addr=<nas-ip>,ro,nfsvers=4" \
  --opt "device=:/export/music" \
  cadence_media
```

NFS permission notes:
- Set `CADENCE_UID` and `CADENCE_GID` in `.env` to a numeric identity permitted to traverse directories and read files on the NFS export.
- NFS server settings such as `root_squash`, `all_squash`, export ACLs, and mapped identities affect container access; changing `CADENCE_UID`/`CADENCE_GID` does not alter ownership on the NFS server.
- Mounting `/media:ro` inside Cadence prevents container writes but does not replace proper NFS server-side read permissions.

### Persistent Database Volume

`compose.yaml` mounts the Compose-managed named volume `cadence_data` (configurable via `CADENCE_DATA_VOLUME`) at `/data` using Docker's default local volume driver, with storage enabled by default (`CADENCE_STORAGE_DATA_DIR=/data`, `CADENCE_STORAGE_BACKUP_DIR=/data/backups`).

Under `/data`, Cadence stores:
- `cadence.db` (SQLite database)
- `cadence.db-wal` and `cadence.db-shm` (WAL sidecars)
- `cadence.db.lock` (cross-process advisory lockfile)
- `/data/backups/` (verified SQLite backups)

Operational requirements:
- Keep `cadence_data` on local POSIX storage suitable for SQLite WAL and cross-process `flock`; **never** place the SQLite database volume on NFS or SMB.
- `docker compose down` preserves named volumes, whereas `docker compose down -v` removes Compose-managed named volumes—do not run `down -v` casually, and never delete `cadence_data` as a routine troubleshooting step.

### UID/GID Ownership Management

`compose.yaml` runs a dedicated one-shot `cadence-init` service before `cadence` starts (`depends_on: cadence-init: condition: service_completed_successfully`). On startup, `cadence-init`:

- Validates that `CADENCE_UID` and `CADENCE_GID` are positive non-zero integers (failing clearly if invalid or `0`).
- Ensures `/data` exists and recursively sets ownership of `cadence_data` (`/data`) to `${CADENCE_UID}:${CADENCE_GID}` while preserving all existing database, WAL, lock, and backup files.
- Never mounts or modifies `/media` (which remains read-only on `cadence`).

Because `cadence` itself starts with `user: "${CADENCE_UID:-10001}:${CADENCE_GID:-10001}"`, the Cadence application always runs as the configured non-root identity on both fresh named volumes and existing volumes after a `CADENCE_UID`/`CADENCE_GID` change—no manual `chown` is required during normal setup. Note that `cadence-init` applies to Compose deployments; standalone `docker run` without Compose still uses the image's default `10001:10001` ownership on `/data`.

### Backup Integration

Create a consistent, verified online backup at any time using Cadence's SQLite-aware backup command:

```sh
docker compose exec cadence cadence backup
```

This writes a verified backup file into `/data/backups/` and applies `CADENCE_STORAGE_BACKUP_RETENTION`.

An external backup container can mount `cadence_data:/data:ro` to archive **completed** backup files from `/data/backups/` to an off-host destination. Do **not** copy `/data/cadence.db` directly while Cadence is running—even a read-only mount does not make a raw file copy of a live WAL-mode database consistent—and never modify or delete Cadence's live database, lockfile, or WAL files from an external tool.

### Restore Procedure

Restoring requires stopping Cadence so the cross-process database lock is released (never run restore concurrently with the running bot or manually overwrite a live SQLite file):

```sh
# 1. Identify a verified backup under /data/backups/
docker compose exec cadence ls -la /data/backups

# 2. Stop Cadence, run offline restore, and restart
docker compose stop cadence
docker compose run --rm --no-deps cadence restore -backup /data/backups/<backup-file>
docker compose up -d

# 3. Verify /healthz and /readyz
docker compose exec cadence wget -qO- http://127.0.0.1:9090/readyz
```

### Migrating from Bind-Mount Deployments

Previous deployments mounted host directories `./data:/data` and `./media:/media:ro`. The current `compose.yaml` uses the `cadence_data` named volume and the external `cadence_media` volume. To migrate safely without losing data:

1. Create an online backup while the old deployment is running (recommended):
   ```sh
   docker compose exec cadence cadence backup
   ```
2. Stop the existing deployment cleanly so SQLite and its WAL/lock files are quiescent:
   ```sh
   docker compose down
   ```
3. Provision the external `cadence_media` volume (see [External NFS Media Volume](#external-nfs-media-volume)) or prepare `compose.override.example.yaml` if keeping `./media`.
4. Create the named database volume and copy your existing `./data` contents into it while Cadence is stopped (preserving original `./data` untouched):
   ```sh
   docker volume create cadence_data
   # Default 10001:10001:
   docker run --rm -v "$(pwd)/data:/src:ro" -v cadence_data:/dst debian:bookworm-slim \
     sh -c 'cp -a /src/. /dst/ && chown -R 10001:10001 /dst'
   # Or, if using custom CADENCE_UID / CADENCE_GID:
   # docker run --rm -v "$(pwd)/data:/src:ro" -v cadence_data:/dst debian:bookworm-slim \
   #   sh -c "cp -a /src/. /dst/ && chown -R ${CADENCE_UID}:${CADENCE_GID} /dst"
   ```
5. Update `.env` (from `env.sample`), start the new deployment (`docker compose up -d --build`), and verify `/healthz`, `/readyz`, and persisted server settings (`!settings` / `/settings`).
6. Keep the original `./data` directory intact until migration is verified. Note that reverting `compose.yaml` alone will not carry back changes written to `cadence_data` after cutover; to roll back with post-cutover data, take a backup or copy from `cadence_data` while stopped.

### Local Development Override

`compose.override.example.yaml` is intentionally named as an example so Docker Compose does not load it automatically. To use a local `./media:/media:ro` bind mount during development while keeping persistent SQLite storage on `cadence_data`:

```sh
docker compose -f compose.yaml -f compose.override.example.yaml --env-file .env up -d
```

### Docker Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `CADENCE_UID` | `10001` | Runtime numeric UID |
| `CADENCE_GID` | `10001` | Runtime numeric GID |
| `CADENCE_DATA_VOLUME` | `cadence_data` | Named SQLite database volume |
| `CADENCE_MEDIA_VOLUME` | `cadence_media` | External read-only media volume |
| `CADENCE_STORAGE_DATA_DIR` | `/data` | SQLite storage directory |
| `CADENCE_STORAGE_DB_PATH` | *(empty)* | Optional explicit database file path override |
| `CADENCE_STORAGE_BACKUP_DIR` | `/data/backups` | Verified backup destination |
| `CADENCE_STORAGE_BACKUP_RETENTION` | `7` | Retained backup count (`0` keeps all) |
| `CADENCE_STORAGE_BUSY_TIMEOUT` | `5s` | SQLite busy timeout |

The repository will document implementation status, development
practices, architecture, and future plans as those materials are
established.

## License

Cadence is licensed under the GNU General Public License, version 3 or
(at your option) any later version. See [LICENSE](LICENSE) for the
complete license text.
