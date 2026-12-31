# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27-bookworm AS builder

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/cadence ./cmd/cadence

FROM debian:bookworm-slim

ARG TARGETARCH
# Pinned yt-dlp standalone PyInstaller binary (The Unlicense) and Deno runtime (MIT)
# for YouTube EJS challenge solving. Verify checksums before updating.
ARG YTDLP_VERSION=2026.12.12
ARG YTDLP_SHA256_AMD64=57fb976d662123be366065e364f0f4a8924007c2988c7b1ca3b309201333cc7a
ARG YTDLP_SHA256_ARM64=13bfe554bc33a4c476a57f95484ddc3003a67d57381002ce2193005b84cbb81a
ARG DENO_VERSION=v2.9.10
ARG DENO_SHA256_AMD64=8ce63c0f2940d01c56d01c24669876398f2308ace98791f0648e882e09cb2b63
ARG DENO_SHA256_ARM64=1bd35139f9c0834e9b79d251584109cbe645954262f6378de313dae527d98e2c

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        unzip \
        wget \
    && set -eu; \
    case "${TARGETARCH:-amd64}" in \
        amd64) \
            ytdlp_asset="yt-dlp_linux"; \
            ytdlp_sha="${YTDLP_SHA256_AMD64}"; \
            deno_asset="deno-x86_64-unknown-linux-gnu.zip"; \
            deno_sha="${DENO_SHA256_AMD64}"; \
            ;; \
        arm64) \
            ytdlp_asset="yt-dlp_linux_aarch64"; \
            ytdlp_sha="${YTDLP_SHA256_ARM64}"; \
            deno_asset="deno-aarch64-unknown-linux-gnu.zip"; \
            deno_sha="${DENO_SHA256_ARM64}"; \
            ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    wget -qO /usr/local/bin/yt-dlp "https://github.com/yt-dlp/yt-dlp/releases/download/${YTDLP_VERSION}/${ytdlp_asset}"; \
    echo "${ytdlp_sha}  /usr/local/bin/yt-dlp" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/yt-dlp; \
    wget -qO /tmp/deno.zip "https://github.com/denoland/deno/releases/download/${DENO_VERSION}/${deno_asset}"; \
    echo "${deno_sha}  /tmp/deno.zip" | sha256sum -c -; \
    unzip -q /tmp/deno.zip deno -d /usr/local/bin; \
    chmod 0755 /usr/local/bin/deno; \
    rm -f /tmp/deno.zip \
    && apt-get purge -y --auto-remove unzip \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 --system cadence \
    && useradd --uid 10001 --gid 10001 --system --no-create-home --shell /usr/sbin/nologin cadence \
    && mkdir -p /media /data \
    && chown 10001:10001 /media /data

COPY --from=builder /out/cadence /usr/local/bin/cadence

ENV CADENCE_MEDIA_FFMPEG_PATH=/usr/bin/ffmpeg \
    CADENCE_MEDIA_YTDLP_PATH=/usr/local/bin/yt-dlp \
    CADENCE_MEDIA_ROOT_DIR=/media

VOLUME ["/media", "/data"]

USER 10001:10001

ENTRYPOINT ["/usr/local/bin/cadence"]
