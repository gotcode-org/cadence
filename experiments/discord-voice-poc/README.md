# Cadence — Discord Voice Technology POC

## Purpose & Boundaries

This directory holds an isolated technical proof of concept (POC) to validate Discord voice connectivity, DAVE end-to-end encryption (MLS), pure-Go Opus audio delivery, multi-guild stream isolation, and reconnection/lifecycle behavior for Cadence.

**Isolation boundaries:**
- Self-contained Go module (`gotcode.org/gotcode/cadence/experiments/discord-voice-poc`) located strictly under `experiments/discord-voice-poc/`.
- No root `go.mod` and no dependencies added to production application code.
- Pure-Go stack (`CGO_ENABLED=0`): DisGo (`v0.20.1-0.20261215225449-1eab7cf492f8`), `dave-go` (`v0.6.0`), and `pion/opus` (`v0.2.0`).
- FFmpeg is excluded from this POC; `libdave` (CGO) is deferred unless live interoperability testing demonstrates that `dave-go` is insufficient.

## Go Toolchain

- `go.mod` declares `go 1.27.0` with `toolchain go1.27.5`.
- Hosts with an older Go installation (such as `go1.24.4`) automatically obtain `go1.27.5` via `GOTOOLCHAIN=auto` without replacing the system-wide Go installation.

## Phase Status

1. **Phase 1–4 (Complete):** Config/redaction (`internal/config`), bounded stats/redacting logging (`internal/observe`), deterministic tone + Opus encoder (`internal/audio`), monotonic `AudioSender`, `GuildSession`, and `SessionManager` (`internal/voice`).
2. **Stage 5A–5B.1 (Complete):** Pure-Go `dave.Factory` + key-free `Snapshot`/`EpochCode` (`internal/dave`), DisGo `Client` lifecycle/event/shutdown wiring (`internal/discord`), and fake-backed integration tests.
3. **Stage 5C-1 (Complete — Offline Harness):** Sole-member DAVE epoch-0 `E2EEActive` fix, structured redacted `Client` lifecycle logs, interactive/scripted console (`internal/control`), `cmd/voicepoc`, and build-tagged live test suite (`internal/discord/live_test.go`).
4. **Stage 5C-2 (Deferred):** Live Discord execution against real Discord servers using provisioned test credentials and human audio verification.

## Security & Credential Handling

- `DISCORD_TOKEN` is read **exclusively** from the environment (`DISCORD_TOKEN`). There is no CLI token flag, and credentials are never written to source code, logs, reports, or disk.
- `internal/config` redacts `Config.Token` across `String()`, `GoString()`, `MarshalText()`, and `slog.LogValuer`.
- `internal/observe` wraps `log/slog` with a recursive `RedactingHandler` that scrubs sensitive attribute keys, groups, `LogValuer` outputs, exact literal token values, bearer/bot auth headers, and secret patterns.
- DisGo and `dave-go` loggers remain clamped at `slog.LevelInfo` or above so raw gateway payloads, voice tokens, session IDs, UDP secret keys, and MLS key material are never emitted at debug level.
- No automatic blind retry loops are used for gateway or voice authentication failures; live operations use explicit bounded timeouts.

## Offline Checks vs Live Execution

**Offline tests and builds** (`go test ./...`, `make test`, `make race`, `make vet`, `make build-nocgo`, `make cross`) never initiate network connections or Discord logins. Live Discord tests live exclusively behind `//go:build live` AND require `POC_RUN_LIVE=1` at runtime.

Run all offline verification gates from `experiments/discord-voice-poc/`:

```bash
gofmt -l .
go test -count=1 ./...
go test -race -count=1 ./...
go test -tags live -run '^$' ./...   # compile-check live tests without running them
go vet ./...
go vet -tags live ./...
CGO_ENABLED=0 go build ./...
make cross
go mod verify
```

## Live Testing Prerequisites (Stage 5C-2)

Before running live validation:

1. **Dedicated test bot application:**
   - Create a separate Discord application/bot in the Discord Developer Portal.
   - Disable **Public Bot** so only the test operator can invite it.
   - Do **not** enable privileged Gateway Intents (`Guilds` and `GuildVoiceStates` are sufficient).
2. **Private test guild(s) & voice channels:**
   - **Guild A (required):** Private test server with two voice channels (`A1`, `A2`) for join, playback, move, and kick/rejoin testing.
   - **Guild B (optional):** Second private server with at least one voice channel (`B1`) for two-guild isolation (`L14`).
   - Enable Developer Mode in Discord to copy Guild and Channel Snowflake IDs.
3. **Least-privilege bot permissions:**
   - Grant only `View Channel`, `Connect`, and `Speak` on the test voice channels (never `Administrator` or `Manage Server`).
4. **Network / firewall:**
   - Allow outbound TCP `443` (`wss://gateway.discord.gg`, `wss://*.discord.media`, Discord REST API).
   - Allow outbound/inbound ephemeral UDP traffic on Discord voice ports for UDP IP discovery and encrypted RTP media.
5. **Human listener client:**
   - Join the target voice channel with an up-to-date Discord desktop/web/mobile client supporting DAVE E2EE to confirm audible playback and the 30-digit privacy verification code.

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `DISCORD_TOKEN` | Yes (live) | — | Bot token (environment-only; never logged) |
| `POC_RUN_LIVE` | Yes (`go test -tags live`) | — | Must be `1` to execute live tests |
| `POC_GUILD_A_ID` | Yes (live tests / `A` alias) | — | Guild A snowflake ID |
| `POC_CHANNEL_A1_ID` | Yes (live tests / `A1` alias) | — | Guild A primary voice channel ID |
| `POC_CHANNEL_A2_ID` | Optional | — | Guild A secondary voice channel ID (move target) |
| `POC_GUILD_B_ID` | Optional | — | Guild B snowflake ID (L14 multi-guild test) |
| `POC_CHANNEL_B1_ID` | Optional | — | Guild B primary voice channel ID |
| `POC_CHANNEL_B2_ID` | Optional | — | Guild B secondary voice channel ID |
| `POC_MOVE_STRATEGY` | Optional | `rejoin` | Channel move strategy (`rejoin` supported; `inplace` rejected) |
| `POC_TONE_HZ` | Optional | `440.0` | Primary sine tone frequency in Hz |
| `POC_ALT_TONE_HZ` | Optional | `550.0` | Alternate frequency used by `skip` without explicit Hz |
| `POC_BEEP_INTERVAL` | Optional | `1s` | Cadence marker beep interval (`0` disables) |
| `POC_BITRATE_BPS` | Optional | `96000` | Opus encoder bitrate in bps (`6000`–`510000`) |
| `POC_VBR` | Optional | `false` | Enable Opus VBR mode |
| `POC_LOG_LEVEL` | Optional | `info` | POC log level (`debug`, `info`, `warn`, `error`) |
| `POC_STATS_INTERVAL` | Optional | `30s` | Periodic runtime stats snapshot log interval |
| `POC_SHUTDOWN_TIMEOUT` | Optional | `5s` | Graceful shutdown deadline |
| `POC_LIVE_PLAY_DURATION` | Optional | `10s` | Duration for `TestLiveL8_ShortContinuousPlaybackPacing` |
| `POC_LIVE_CYCLES` | Optional | `3` | Join/move/leave cycles for `TestLiveL13_RepeatedJoinMoveLeaveCycles` |

## Running the Experimental Binary (`cmd/voicepoc`)

Build and run interactively (from `experiments/discord-voice-poc/`, with env vars exported in your shell):

```bash
export DISCORD_TOKEN="..."
export POC_GUILD_A_ID="..."
export POC_CHANNEL_A1_ID="..."
export POC_CHANNEL_A2_ID="..."

CGO_ENABLED=0 go run ./cmd/voicepoc
```

Or run deterministically from a stdin script:

```bash
CGO_ENABLED=0 go run ./cmd/voicepoc <<'EOF'
join A A1
dave A wait
status
sleep 5s
skip A 550
sleep 3s
pause A
sleep 2s
resume A
sleep 3s
move A A2
dave A wait
stats gc
leave A
quit
EOF
```

Logs go to `stderr` (redacted JSON); console prompts and command output go to `stdout`. Send `SIGINT`/`SIGTERM` or `quit` for bounded graceful shutdown.

### Console Commands

- `join <guild|label> [channel|alias]` — Connect to voice channel (`channel` defaults to the preset's first channel, e.g., `join A` or `join A A1`).
- `move <guild|label> <channel|alias>` — Move guild to another channel via `MoveStrategyRejoin`.
- `skip <guild|label> [freq_hz]` — Change tone frequency live without resetting transport.
- `pause <guild|label>` — Pause tone output (sends 5-frame silence trail + `SpeakingFlagNone`, retains connection).
- `resume <guild|label>` — Resume tone output.
- `leave <guild|label>` — Leave the voice channel cleanly.
- `status` — Show per-guild session state, DAVE status, and sender counters.
- `dave <guild|label> [wait]` — Inspect DAVE snapshot/stats and public 30-digit `EpochCode` (`wait` blocks until E2EE is ready).
- `stats [gc]` — Print runtime goroutine, heap, GC, open-FD, and sender metrics.
- `sleep <duration>` — Wait deterministically in scripted runs.
- `help` / `quit` — Print usage or exit cleanly.

## Running Automated Live Tests

To execute the build-tagged live suite after provisioning prerequisites:

```bash
export POC_RUN_LIVE=1
export DISCORD_TOKEN="..."
export POC_GUILD_A_ID="..."
export POC_CHANNEL_A1_ID="..."
# Optional:
export POC_CHANNEL_A2_ID="..."
export POC_GUILD_B_ID="..."
export POC_CHANNEL_B1_ID="..."

make live
```

## Human Live Verification Procedure

Automated `FramesSent > 0` counters prove local Opus encoding, DAVE encryption, AEAD sealing, and UDP socket transmission, **not** that Discord decoded and played audio cleanly. During live validation with a human listener in the target voice channel:

1. **DAVE Verification Code Comparison:**
   - Join the test voice channel in an E2EE-capable Discord client.
   - Run `dave A wait` in `voicepoc` (or check `TestLiveL2toL5_VoiceJoinDAVEE2EEAndEpoch` output).
   - Confirm the Discord call UI shows **End-to-End Encrypted** and compare the UI's 30-digit Voice Privacy Verification Code against the `epoch_code` printed by `voicepoc`.
2. **Audible Playback & Timing Check:**
   - Confirm clean audible `440 Hz` sine tone with crisp `1000 Hz` 1-second cadence beeps and lit green speaking ring on the bot.
   - Issue `skip A 550` and confirm an immediate smooth pitch jump without clicks or stalls.
   - Issue `pause A`, verify silence and speaking ring turn-off within ~100 ms, then issue `resume A`.
   - Test a moderator UI disconnect ("Disconnect" the bot in Guild A) and confirm `voicepoc` reports `disconnected` / cleans up before a fresh `join A A1` succeeds.
