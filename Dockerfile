# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# Stage 1 — build
# Uses a Debian-based Go image so CGO (required by go-sqlite3) works cleanly.
# ---------------------------------------------------------------------------
FROM golang:1.22-bookworm AS builder

# Install gcc/libc-dev for CGO
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Cache dependency downloads separately from source
COPY go.mod go.sum ./
RUN go mod download

# Copy source
COPY . .

# Build a statically-linked binary.
# CGO_ENABLED=1 is required for go-sqlite3.
RUN CGO_ENABLED=1 GOOS=linux \
    go build \
        -ldflags="-s -w" \
        -o /cas \
        ./cmd/cas

# ---------------------------------------------------------------------------
# Stage 2 — runtime
# Debian slim keeps glibc and wget (for healthcheck); ~30 MB total image.
# ---------------------------------------------------------------------------
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        wget \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data

COPY --from=builder /cas /usr/local/bin/cas
COPY healthcheck.sh /usr/local/bin/cas-healthcheck
# Normalize line endings: a CRLF shebang makes the healthcheck fail to exec.
RUN tr -d '\r' < /usr/local/bin/cas-healthcheck > /usr/local/bin/cas-healthcheck.tmp \
    && mv /usr/local/bin/cas-healthcheck.tmp /usr/local/bin/cas-healthcheck \
    && chmod +x /usr/local/bin/cas-healthcheck

# Data directory — mount a host path here to persist the SQLite database
VOLUME ["/data"]

EXPOSE 8080

# Graceful shutdown via SIGTERM
STOPSIGNAL SIGTERM

# Environment variable defaults (all overridable via docker run / Compose)
# The rate-limit values are cold-start fallbacks only: CAS runs on the
# ratelimit-limit / ratelimit-policy / ratelimit-remaining headers, and on the
# Retry-After NS reports for a 429.
ENV CAS_PORT=8080 \
    CAS_DB_PATH=/data/cas.db \
    CAS_NATION_DB_PATH=/data/nation.db \
    CAS_INTENT_MODE=enforce \
    CAS_AGING_WEIGHT=1.0 \
    CAS_MAX_QUEUE=100 \
    CAS_TICKET_TTL_SEC=10 \
    CAS_APPLIANCE_MAX_FRACTION=0.7 \
    CAS_APPLIANCE_MAX_PER_WINDOW=0 \
    CAS_APPLIANCE_ACTIVE_WINDOW_MULT=2 \
    CAS_BUCKET_LIMIT=50 \
    CAS_POLICY_WINDOW_SEC=30 \
    CAS_SUSTAINED_LIMIT=300 \
    CAS_SUSTAINED_WINDOW_SEC=900 \
    CAS_SUSTAINED_MIN_LIMIT=25 \
    CAS_SUSTAINED_MAX_LIMIT=1200

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/cas-healthcheck"]

ENTRYPOINT ["/usr/local/bin/cas"]
