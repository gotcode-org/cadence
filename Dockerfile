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

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        wget \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 --system cadence \
    && useradd --uid 10001 --gid 10001 --system --no-create-home --shell /usr/sbin/nologin cadence \
    && mkdir -p /media /data \
    && chown 10001:10001 /media /data

COPY --from=builder /out/cadence /usr/local/bin/cadence

ENV CADENCE_MEDIA_FFMPEG_PATH=/usr/bin/ffmpeg \
    CADENCE_MEDIA_ROOT_DIR=/media

VOLUME ["/media", "/data"]

USER 10001:10001

ENTRYPOINT ["/usr/local/bin/cadence"]
