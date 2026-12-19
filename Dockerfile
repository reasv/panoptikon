# Panoptikon container image: ONE process (the Rust gateway) with TWO
# listeners — a private admin listener (6342, allow-all policy) and a public
# listener (6339, restricted ruleset). This replaces the Python-era
# nginx + two-UI-service compose stack. Distributable compose file:
# deploy/docker-compose.yml.
#
# Build (from a checkout with submodules):  docker build -t panoptikon .
# CUDA variant:  docker build --build-arg ACCELERATOR=cuda -t panoptikon:cuda .
# ROCm variant:  docker build --build-arg ACCELERATOR=rocm -t panoptikon:rocm .
#
# linux/amd64 only: the Python inference lockfile excludes linux/aarch64
# (torch's pinned triton publishes no aarch64 wheels).

# ---- UI build: Next.js standalone bundle, embedded into the binary ----
FROM node:24.22.1-trixie-slim AS ui-build
WORKDIR /ui
COPY ui/ ./
ENV BUILD_STANDALONE=true
# Next.js does not copy static assets into the standalone output; the bundle
# is assembled by hand per docs/architecture.md.
RUN npm ci \
    && npm run build \
    && cp -r .next/static .next/standalone/.next/static \
    && if [ -d public ]; then cp -r public .next/standalone/public; fi \
    && test -f .next/standalone/server.js

# ---- Rust build: bundled binary (embeds the Python source set + UI) ----
# Built on the same Ubuntu release as the runtime stage so the binary never
# links glibc symbols newer than what the runtime provides.
FROM ubuntu:24.04 AS rust-build
# `build-essential` is load-bearing beyond the -sys crates' headers: the WebP
# encoder (libwebp-sys) vendors its C sources and builds them with `cc` alone
# -- no cmake, no nasm -- so a C compiler is all the thumbnail encoders need.
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential pkg-config libssl-dev curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable
ENV PATH="/root/.cargo/bin:${PATH}"
WORKDIR /src
# .cargo/config.toml sets LIBSQLITE3_FLAGS so the bundled SQLite includes
# the math functions PQL's POW() expressions need.
COPY .cargo/ .cargo/
COPY Cargo.toml Cargo.lock ./
COPY panoptikon/ panoptikon/
# All workspace members must be present for cargo to load the workspace,
# even though only -p panoptikon is built.
COPY panoptikon-config/ panoptikon-config/
COPY panoptikon-clipboard/ panoptikon-clipboard/
COPY panoptikon-desktop/src-tauri/ panoptikon-desktop/src-tauri/
COPY python/ python/
COPY config/ config/
COPY --from=ui-build /ui/.next/standalone /ui-bundle
ENV PANOPTIKON_UI_BUNDLE=/ui-bundle
RUN cargo build --release -p panoptikon --features bundled,bundled-ui

# ---- Runtime: Ubuntu LTS + native Node.js + the managed Python venv ----
FROM ubuntu:24.04
# ffmpeg/ffprobe come from apt (wired via [jobs] in docker.toml) instead of
# the venv's pip static-ffmpeg. libgl1/libglib2.0-0t64/libsm6/libxext6/
# libxrender1: OpenCV (EasyOCR) runtime libraries. curl: the healthcheck.
# Node.js 24 (the UI server) via the NodeSource repo.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ffmpeg libgl1 libglib2.0-0t64 libsm6 libxext6 libxrender1 \
        curl ca-certificates \
    && curl -fsSL https://deb.nodesource.com/setup_24.x | bash - \
    && apt-get install -y --no-install-recommends nodejs=24.22.1-1nodesource1 \
    && rm -rf /var/lib/apt/lists/*

# Headless Chrome for HTML thumbnails/extraction. google-chrome-stable lands
# at /usr/bin/google-chrome-stable, which the renderer's built-in search order
# finds (files.rs). It runs with --no-sandbox/--disable-dev-shm-usage inside
# the container (config/server/docker.toml [jobs] html_renderer_args), which
# Chromium requires as a non-root user under Docker's default seccomp.
RUN curl -fsSL https://dl.google.com/linux/linux_signing_key.pub \
        -o /usr/share/keyrings/google-chrome.asc \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/google-chrome.asc] https://dl.google.com/linux/chrome/deb/ stable main" \
        > /etc/apt/sources.list.d/google-chrome.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends google-chrome-stable \
    && rm -rf /var/lib/apt/lists/*

# The exact uv release `panoptikon setup` pins (setup.rs UV_VERSION): found
# on PATH, it is used as-is and setup skips its own download.
COPY --from=ghcr.io/astral-sh/uv:0.11.28 /uv /usr/local/bin/uv

LABEL org.opencontainers.image.source="https://github.com/reasv/panoptikon" \
      org.opencontainers.image.description="Panoptikon local multimodal media search engine" \
      org.opencontainers.image.licenses="AGPL-3.0-or-later"

COPY --from=rust-build /src/target/release/panoptikon /usr/local/bin/panoptikon

WORKDIR /app
COPY config/server/docker.toml config/server/docker.toml
COPY config/inference/example.toml config/inference/example.toml
# The root of every relative path (runtime/, data/, config/) and the config in
# it, so a process started in another working directory still finds the
# environment set up below. Login sessions (SSH on a rented GPU host) do not
# inherit ENV; they read /etc/environment.
ENV PANOPTIKON_ROOT=/app
ENV PANOPTIKON_CONFIG_PATH=/app/config/server/docker.toml
# uv hardlinks from its cache by default, which fails on some storage drivers
# (overlay2 on ZFS); copying always works. Set so a `panoptikon setup` re-run
# inside the container, login sessions included, inherits it.
ENV UV_LINK_MODE=copy
# Model caches on the cache volume for every uid, and for a login session as
# root, which keeps root's HOME: Hugging Face, torch and uv follow
# XDG_CACHE_HOME; EasyOCR otherwise keeps its weights in ~/.EasyOCR; torch's
# compile cache otherwise asks getpass for a user name, which fails for a uid
# the image has no entry for.
ENV XDG_CACHE_HOME=/home/ubuntu/.cache \
    EASYOCR_MODULE_PATH=/home/ubuntu/.cache/EasyOCR \
    TORCHINDUCTOR_CACHE_DIR=/home/ubuntu/.cache/torchinductor
RUN env | grep -E '^(PANOPTIKON_|UV_LINK_MODE=|XDG_CACHE_HOME=|EASYOCR_MODULE_PATH=|TORCHINDUCTOR_CACHE_DIR=)' \
        >> /etc/environment
# HOME is the same for every process the container starts, root included, so
# models download to the cache volume (/home/ubuntu/.cache).
ENV HOME=/home/ubuntu
# The NVIDIA container runtime injects driver libraries per this list; its
# default when unset is compute,utility, which OMITS libnvidia-encode — video
# transcoding's nvenc would silently fall back to software. Inert without the
# NVIDIA runtime, so safe for the CPU image too.
ENV NVIDIA_DRIVER_CAPABILITIES=compute,utility,video

# Provision the Python inference environment at build time so first boot is
# fast: extracts the embedded Python source set to /app/runtime and creates
# the venv with the PATH-installed uv. ACCELERATOR: cpu (default), cuda
# (CUDA 12.8 wheels — run the container with --gpus all) or rocm (ROCm 7.2
# wheels, which bundle the ROCm libraries — see deploy/docker-compose.rocm.yml).
# Dropped in the
# same layer: the uv wheel cache (the venv keeps its own copies) and the
# ffmpeg/ffprobe binaries setup's static-ffmpeg prefetch downloads — the
# image wires the apt ffmpeg via [jobs] in docker.toml instead.
#
# /app and /home/ubuntu belong to the runtime user (ubuntu:24.04's built-in
# uid-1000 `ubuntu` user) and to group 0 with the owner's permissions, so the
# image also runs under any other uid in group 0 (Docker's group for a uid the
# image has no entry for). A named volume mounted there takes this ownership on
# first use (Docker creates missing mountpoints as root). Done in the layer that
# creates the venv so it is not copied into a second layer.
ARG ACCELERATOR=cpu
RUN panoptikon setup --accelerator ${ACCELERATOR} \
    && cp /app/runtime/venv/lib/python*/site-packages/pypdfium2_raw/libpdfium.so \
          /app/libpdfium.so \
    && uv cache clean \
    && rm -rf /app/runtime/venv/lib/python*/site-packages/static_ffmpeg/bin \
    && mkdir -p /app/data /home/ubuntu/.cache \
    && chown -R ubuntu:0 /app /home/ubuntu \
    && chmod -R g=u /app /home/ubuntu
# Numeric, so Kubernetes runAsNonRoot can verify it; Docker resolves it to the
# same `ubuntu` entry and groups.
USER 1000

# 6342 private admin, 6339 public restricted (see config/server/docker.toml).
EXPOSE 6342 6339
HEALTHCHECK --interval=30s --timeout=5s --start-period=120s \
    CMD curl -fsS http://127.0.0.1:6342/api/client-config > /dev/null || exit 1
ENTRYPOINT ["panoptikon"]
