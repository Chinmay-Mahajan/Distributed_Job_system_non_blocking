#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

echo "[*] Step 1/2: Compiling Linux release broker & Zygote C binaries offline..."
docker run --rm \
    -v "$PROJECT_ROOT":/build \
    -v "$HOME/.cargo/registry":/usr/local/cargo/registry \
    -w /build \
    rust:bookworm \
    bash -c "cargo build --release --offline --target-dir /build/target-linux && \
             gcc -O2 -Wall -Wextra -shared -fPIC zygote/sandbox_helper.c -o zygote/libzygote_sandbox.so && \
             gcc -O2 -Wall -Wextra zygote/zygote_launcher.c -o zygote/zygote_launcher"

echo "[*] Step 2/2: Packaging distjob-broker:latest Docker image..."
docker compose -f cluster/docker-compose.cluster.yml build broker-1

echo "[✓] distjob-broker:latest built successfully!"
