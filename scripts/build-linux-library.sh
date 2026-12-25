#!/usr/bin/env bash
# Build the release library for a Linux target in the PyPA image of its wheel's platform tag:
#   docker run --rm -v "$PWD:$PWD" -w "$PWD" <image> scripts/build-linux-library.sh <target>
set -euo pipefail

target="$1"
curl -fsSL --retry 5 https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain none
PATH="$HOME/.cargo/bin:$PATH"
scripts/fetch-google-cloud-rust.sh

if [[ $target == *-musl ]]; then
  # Rust builds shared libraries for musl only with this flag, and then expects libgcc_s.so.1,
  # which Alpine doesn't install by default. Link the static unwinder in its place.
  export RUSTFLAGS="-C target-feature=-crt-static"
  echo 'INPUT(-lgcc_eh)' > /usr/lib/libgcc_s.so
fi
cargo build --release --features strip-logging --target "$target"

# The image has the oldest libc that the wheel tag allows, so a library that needs more fails here.
[[ $target != *-musl ]] || rm /usr/lib/libgcc_s.so.1
python3 -c '
import ctypes, sys
library = ctypes.CDLL(sys.argv[1])
library.AdbcSpannerInit, library.AdbcDriverInit
' "target/$target/release/libspanner_adbc.so"
