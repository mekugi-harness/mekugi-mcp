FROM ubuntu:26.04 AS rust-base

ARG TARGETARCH
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    curl \
    git \
    jq \
    libssl-dev \
    pkg-config \
    unzip \
    && rm -rf /var/lib/apt/lists/*

ENV PATH="/root/.cargo/bin:${PATH}"
RUN curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable

FROM rust-base AS mekugi-host

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ARG TARGETARCH
ARG MEKUGI_VERSION=main
ARG MEKUGI_REPO=mekugi-harness/mekugi
ARG MEKUGI_CACHE_BUST=""

COPY scripts/fetch-mekugi-host.sh /usr/local/bin/fetch-mekugi-host.sh
RUN --mount=type=secret,id=GITHUB_TOKEN \
    --mount=type=cache,id=cargo-registry,target=/root/.cargo/registry \
    --mount=type=cache,id=cargo-git,target=/root/.cargo/git \
    --mount=type=cache,id=mekugi-host-target-${TARGETARCH},target=/tmp/mekugi-target \
    : "${MEKUGI_CACHE_BUST}" && \
    MEKUGI_CARGO_TARGET_DIR=/tmp/mekugi-target \
    /usr/local/bin/fetch-mekugi-host.sh \
      --repo "${MEKUGI_REPO}" \
      --version "${MEKUGI_VERSION}" \
      --arch "${TARGETARCH}" \
      --bin-out /out/codex-code-mode-host \
      --rev-out /out/SOURCE_REVISION

FROM rust-base AS rust-builder

ARG TARGETARCH
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY proto ./proto
COPY crates ./crates

RUN --mount=type=cache,id=cargo-registry,target=/root/.cargo/registry \
    --mount=type=cache,id=cargo-git,target=/root/.cargo/git \
    --mount=type=cache,id=devbox-target-${TARGETARCH},target=/build/target \
    cargo build --release --locked -p mekugi-devbox \
    && cp /build/target/release/mekugi-devbox /usr/local/bin/mekugi-devbox

FROM ubuntu:26.04

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ARG TARGETARCH
ARG MEKUGI_VERSION=main
ARG MEKUGI_REPO=mekugi-harness/mekugi
ARG DOTFILES_SETUP_URL=https://raw.githubusercontent.com/yusing/agentic-dotfiles/main/setup.sh
ARG DOTFILES_TOOLS=agent,go,rust,browser

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    DEVBOX_WORKDIR=/workspace \
    DEVBOX_HOST=0.0.0.0 \
    DEVBOX_PORT=8080 \
    DEVBOX_GRPC_ADDR=0.0.0.0:50052 \
    CODE_MODE_HOST_BIN=/usr/local/bin/codex-code-mode-host \
    CODE_MODE_HOST_TARGET=127.0.0.1:50051 \
    CODE_MODE_DOCS_PATH=/usr/local/share/mekugi/code-mode-docs.json

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    sudo \
    && echo 'ubuntu ALL=(ALL) NOPASSWD: ALL' > /etc/sudoers.d/ubuntu \
    && chmod 0440 /etc/sudoers.d/ubuntu \
    && mkdir -p /workspace \
    && chown ubuntu:ubuntu /workspace \
    && rm -rf /var/lib/apt/lists/*

# Copy resolved codex-code-mode-host and SOURCE_REVISION (release tag, branch, or commit SHA).
COPY --from=mekugi-host /out/codex-code-mode-host /usr/local/bin/codex-code-mode-host
COPY --from=mekugi-host /out/SOURCE_REVISION /usr/local/share/mekugi/SOURCE_REVISION

# Bootstrap user environment and Linuxbrew as non-root user ubuntu.
USER ubuntu
ENV HOME=/home/ubuntu \
    AGENT_BROWSER_ENGINE=chrome \
    PATH="/home/ubuntu/.local/bin:/home/ubuntu/.local/share/mise/shims:/home/ubuntu/go/bin:/home/ubuntu/.bun/bin:/home/linuxbrew/.linuxbrew/bin:/home/linuxbrew/.linuxbrew/sbin:${PATH}"
WORKDIR /home/ubuntu

RUN --mount=type=secret,id=GITHUB_TOKEN \
    if [ -s /run/secrets/GITHUB_TOKEN ]; then export GITHUB_TOKEN="$(cat /run/secrets/GITHUB_TOKEN)"; fi \
    && curl -fsSL "${DOTFILES_SETUP_URL}" | RUSTC_WRAPPER="" bash -s -- --tools="${DOTFILES_TOOLS}" \
    && sudo rm -rf /var/lib/apt/lists/*

USER root
COPY --from=rust-builder /usr/local/bin/mekugi-devbox /usr/local/bin/mekugi-devbox
RUN set -eu; \
    rev="$(tr -d '[:space:]' < /usr/local/share/mekugi/SOURCE_REVISION)"; \
    base="https://raw.githubusercontent.com/${MEKUGI_REPO}/${rev}"; \
    curl -fsSL "${base}/codex-rs/code-mode-protocol/src/description.rs" -o /tmp/description.rs; \
    /usr/local/bin/mekugi-devbox --extract-docs \
      --repo "${MEKUGI_REPO}" \
      --ref "${rev}" \
      --source-file /tmp/description.rs \
      --output /usr/local/share/mekugi/code-mode-docs.json; \
    rm -f /tmp/description.rs

USER ubuntu
WORKDIR /workspace

EXPOSE 8080 50052

HEALTHCHECK --interval=10s --timeout=5s --start-period=10s --retries=5 \
    CMD curl -fsS http://127.0.0.1:8080/health >/dev/null || exit 1

CMD ["/usr/local/bin/mekugi-devbox"]
