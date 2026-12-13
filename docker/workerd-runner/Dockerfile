# syntax=docker/dockerfile:1.10.0

# MARK: Rust builder
FROM ghcr.io/rivet-dev/rivet/engine-base-builder:a36b881 AS builder

ARG CARGO_BUILD_MODE=release
ARG STRIP_BINARY=true

WORKDIR /app
COPY . .

RUN RUST_TOOLCHAIN="$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)" && \
    rustup toolchain install "${RUST_TOOLCHAIN}" --profile minimal && \
    rustup default "${RUST_TOOLCHAIN}"

RUN \
    --mount=type=cache,target=/usr/local/cargo/git,id=workerd-runner-cargo-git \
    --mount=type=cache,target=/usr/local/cargo/registry,id=workerd-runner-cargo-registry \
    --mount=type=cache,target=/app/target,id=workerd-runner-target \
    if [ "$CARGO_BUILD_MODE" = "release" ]; then \
        cargo build -p rivet-workerd-runner --bin rivet-workerd-runner --release; \
    else \
        cargo build -p rivet-workerd-runner --bin rivet-workerd-runner; \
    fi && \
    mkdir -p /app/dist && \
    cp "target/${CARGO_BUILD_MODE}/rivet-workerd-runner" /app/dist/rivet-workerd-runner && \
    if [ "$STRIP_BINARY" = "true" ]; then strip /app/dist/rivet-workerd-runner; fi

# MARK: Fetch unmodified upstream workerd binary
FROM debian:bookworm-slim AS workerd-fetch

ARG TARGETARCH
ARG WORKERD_VERSION=v1.20261210.1

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl gzip && \
    rm -rf /var/lib/apt/lists/* && \
    case "${TARGETARCH}" in \
        amd64) WORKERD_ARCH="workerd-linux-64" ;; \
        arm64) WORKERD_ARCH="workerd-linux-arm64" ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac && \
    curl -fsSL "https://github.com/cloudflare/workerd/releases/download/${WORKERD_VERSION}/${WORKERD_ARCH}.gz" \
        -o /tmp/workerd.gz && \
    gunzip -c /tmp/workerd.gz > /usr/local/bin/workerd && \
    chmod +x /usr/local/bin/workerd && \
    rm -f /tmp/workerd.gz

# MARK: Runtime image
FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.source=https://github.com/caredai/rivet
LABEL org.opencontainers.image.description="Rivet V8 Isolate Runner supervised over unmodified workerd"

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates libstdc++6 libgcc-s1 && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin rivet

COPY --from=builder /app/dist/rivet-workerd-runner /usr/local/bin/rivet-workerd-runner
COPY --from=workerd-fetch /usr/local/bin/workerd /usr/local/bin/workerd

USER rivet

ENV RIVET_WORKERD_BIN=/usr/local/bin/workerd \
    RIVET_WORKERD_CONTROL_ADDR=0.0.0.0:6480 \
    RIVET_WORKERD_BRIDGE_UDS=/tmp/rivet-host-bridge.sock

EXPOSE 6480

ENTRYPOINT ["/usr/local/bin/rivet-workerd-runner"]
