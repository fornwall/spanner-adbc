#!/usr/bin/env bash
# Run a command against a disposable Cloud Spanner emulator.
# Usage: scripts/with-emulator.sh cargo test --test integration --test ffi_lifecycle
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/backend.sh"
: "${1:?usage: $0 <command> [args...]}"

start_emulator
"$@"
