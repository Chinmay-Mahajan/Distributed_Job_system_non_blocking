#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OS_TYPE="$(uname -s)"

if [ "$OS_TYPE" = "Darwin" ]; then
    echo "[*] Building Zygote C binaries inside nsjail-dev container..."
    docker exec nsjail-dev bash -c "
        gcc -O2 -Wall -Wextra -shared -fPIC /workspace/zygote/sandbox_helper.c -o /workspace/zygote/libzygote_sandbox.so &&
        gcc -O2 -Wall -Wextra /workspace/zygote/zygote_launcher.c -o /workspace/zygote/zygote_launcher
    "
else
    echo "[*] Building Zygote C binaries natively on Linux..."
    gcc -O2 -Wall -Wextra -shared -fPIC "$SCRIPT_DIR/sandbox_helper.c" -o "$SCRIPT_DIR/libzygote_sandbox.so"
    gcc -O2 -Wall -Wextra "$SCRIPT_DIR/zygote_launcher.c" -o "$SCRIPT_DIR/zygote_launcher"
fi

echo "[✓] Built libzygote_sandbox.so and zygote_launcher successfully."
