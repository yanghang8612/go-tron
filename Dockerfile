# syntax=docker/dockerfile:1

ARG RUST_VERSION=1-bookworm
ARG GO_VERSION=1.27.4
ARG DEBIAN_VERSION=bookworm-slim

# -----------------------------------------------------------------------------
# Stage 1: Build librustzcash static archive (Sapling zk-SNARK C ABI)
# -----------------------------------------------------------------------------
FROM rust:${RUST_VERSION} AS rust-builder

WORKDIR /src
COPY third_party/librustzcash ./third_party/librustzcash
COPY scripts/strip_zksnark_lto.sh ./scripts/strip_zksnark_lto.sh

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    set -eu; \
    if [ ! -f third_party/librustzcash/Cargo.toml ]; then \
      echo "ERROR: third_party/librustzcash submodule is missing. Run 'git submodule update --init --recursive' first." >&2; \
      exit 1; \
    fi; \
    cd /src/third_party/librustzcash; \
    cargo build --release --manifest-path librustzcash/Cargo.toml; \
    cd /src; \
    chmod +x scripts/strip_zksnark_lto.sh; \
    ./scripts/strip_zksnark_lto.sh third_party/librustzcash/target/release/librustzcash.a

# -----------------------------------------------------------------------------
# Stage 2: Build gtron (CGO + Sapling + libsecp256k1) and auxiliary tools
# -----------------------------------------------------------------------------
FROM golang:${GO_VERSION}-bookworm AS go-builder

ARG GIT_COMMIT=""
ARG GIT_DATE=""
ARG SAPLING_TAGS="sapling"

WORKDIR /src

# Prime Go module cache before copying full source tree.
# third_party/pebble is referenced by go.mod's local replace directive.
COPY go.mod go.sum ./
COPY third_party/pebble ./third_party/pebble
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
COPY --from=rust-builder \
    /src/third_party/librustzcash/target/release/librustzcash.a \
    /src/third_party/librustzcash/target/release/librustzcash.a

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    mkdir -p /out; \
    VERSION_PKG="github.com/tronprotocol/go-tron/version"; \
    LDFLAGS="-X ${VERSION_PKG}.GitCommit=${GIT_COMMIT} -X ${VERSION_PKG}.GitDate=${GIT_DATE}"; \
    CGO_ENABLED=1 go build -tags="${SAPLING_TAGS}" -ldflags="${LDFLAGS}" -o /out/gtron ./cmd/gtron; \
    CGO_ENABLED=0 go build -ldflags="${LDFLAGS}" -o /out/gtron-replay ./cmd/gtron-replay; \
    CGO_ENABLED=0 go build -ldflags="${LDFLAGS}" -o /out/db-compare ./cmd/db-compare; \
    CGO_ENABLED=0 go build -ldflags="${LDFLAGS}" -o /out/txsign ./cmd/txsign; \
    /out/gtron version | grep -Fq "sapling: enabled"

# -----------------------------------------------------------------------------
# Stage 3: Minimal Debian Bookworm runtime (glibc matches go-builder)
# -----------------------------------------------------------------------------
FROM debian:${DEBIAN_VERSION}

LABEL org.opencontainers.image.title="go-tron" \
      org.opencontainers.image.description="TRON full and archive node client written in Go" \
      org.opencontainers.image.licenses="LGPL-3.0-only"

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates tzdata && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 10001 gtron && \
    useradd --uid 10001 --gid 10001 --home-dir /data --no-create-home --shell /usr/sbin/nologin gtron && \
    mkdir -p /data /data/zcash-params && \
    chown -R gtron:gtron /data

COPY --from=go-builder /out/gtron /usr/local/bin/gtron
COPY --from=go-builder /out/gtron-replay /usr/local/bin/gtron-replay
COPY --from=go-builder /out/db-compare /usr/local/bin/db-compare
COPY --from=go-builder /out/txsign /usr/local/bin/txsign

USER gtron
WORKDIR /data

# Mount TRON's sapling-spend.params and sapling-output.params into /data/zcash-params
# (or override ZCASH_PARAMS_DIR / GTRON_ZKSNARK_PARAMS) for shielded transactions.
# Cap glibc malloc arenas so Pebble manual.New (C.calloc) does not fragment RSS.
ENV ZCASH_PARAMS_DIR=/data/zcash-params \
    MALLOC_ARENA_MAX=4

VOLUME ["/data"]

# P2P TCP/UDP, TRON HTTP API, JSON-RPC/WS, gRPC, Prometheus metrics
EXPOSE 18888/tcp 18888/udp 8090/tcp 8545/tcp 50051/tcp 6061/tcp

STOPSIGNAL SIGTERM

ENTRYPOINT ["gtron"]
CMD ["--datadir", "/data"]
