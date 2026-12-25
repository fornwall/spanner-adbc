#!/usr/bin/env bash
# Run Apache Arrow's ADBC C++ validation suite against the driver, on the configured backend or a
# new emulator. See adbc-validation/README.md.
#
#   scripts/run-adbc-validation.sh                # EXCLUDED cases must fail and no others
#   scripts/run-adbc-validation.sh --check-drift  # build, and check EXCLUDED without a database
#
# Sanitizers:
#   ADBC_VALIDATION_SANITIZE=address,undefined    # C++ harness and libraries
#   ADBC_VALIDATION_RUST_SANITIZE=address         # also the driver; needs clang and rust-src
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [ "$#" -gt 0 ] && [ "$*" != --check-drift ]; then
  echo "usage: $0 [--check-drift]" >&2
  exit 2
fi

# Prefer adapting dialect-specific SQL in SpannerQuirks::RewriteSql to excluding a case.
EXCLUDED=(
  # Duration and Interval have no supported column mapping; the emulator also
  # rejects INTERVAL columns. UInt64 cannot fit losslessly in INT64, and the
  # suite cannot express a NUMERIC/Decimal128 round-trip for this case.
  SpannerStatementTest.SqlIngestDuration
  SpannerStatementTest.SqlIngestInterval
  SpannerStatementTest.SqlIngestUInt64
)
excluded="$(IFS=:; echo "${EXCLUDED[*]}")"

sanitize="${ADBC_VALIDATION_SANITIZE:-}"
rust_sanitize="${ADBC_VALIDATION_RUST_SANITIZE:-}"
# Leaks aren't checked, because the driver's runtime lives as long as the process.
export ASAN_OPTIONS="detect_leaks=0:${ASAN_OPTIONS:-}"
export UBSAN_OPTIONS="print_stacktrace=1:${UBSAN_OPTIONS:-}"

if [ -n "$rust_sanitize" ]; then
  # Rust uses compiler-rt's sanitizer runtime, so C++ has to as well.
  export CC="${CC:-clang}" CXX="${CXX:-clang++}"
  target="$(rustc --print host-tuple)"
  RUSTC_BOOTSTRAP=1 RUSTFLAGS="-Zsanitizer=$rust_sanitize --cfg asan_canary ${RUSTFLAGS:-}" \
    cargo build -Zbuild-std --target "$target"
  library="$PWD/target/$target/debug/libspanner_adbc.so"
  # The suite would also pass, proving nothing, if ASan didn't see what Rust does.
  "$CXX" -std=c++17 -fsanitize=address adbc-validation/asan_canary.cc -o target/asan_canary -ldl
  report="$(target/asan_canary "$library" 2>&1)" || true
  if [[ $report != *'AddressSanitizer: heap-buffer-overflow'* ]]; then
    echo "$report"
    echo "ASan missed the canary's overflow" >&2
    exit 1
  fi
else
  cargo build
  library="$PWD/target/debug/libspanner_adbc.so"
  [ -f "$library" ] || library="$PWD/target/debug/libspanner_adbc.dylib"
fi

# One build tree per mode, because CMake's cache keeps the first compiler and flags.
build_dir="${ADBC_VALIDATION_BUILD_DIR:-.adbc-validation-build${sanitize:+-san}${rust_sanitize:+-rust}}"
cmake -S adbc-validation -B "$build_dir" -DCMAKE_BUILD_TYPE=Release \
  -DSPANNER_VALIDATION_SANITIZE="$sanitize"
cmake --build "$build_dir" --target spanner_validation -j "$(getconf _NPROCESSORS_ONLN)"
suite="$build_dir/spanner_validation"

# A case renamed upstream would otherwise stay in the list unnoticed.
if [ "$("$suite" --gtest_list_tests --gtest_filter="$excluded" | grep -c '^  ')" != "${#EXCLUDED[@]}" ]; then
  echo "EXCLUDED names a case that the suite doesn't have" >&2
  exit 1
fi
if [ "${1:-}" = --check-drift ]; then
  exit
fi

source scripts/backend.sh
select_database
export ADBC_SPANNER_LIBRARY="$library"

"$suite" --gtest_filter="-$excluded"

# A case that passes or skips doesn't need its exclusion. A crash leaves out this summary line.
results="$("$suite" --gtest_filter="$excluded" 2>&1)" || true
if [[ $results != *"[  FAILED  ] ${#EXCLUDED[@]} test"* ]]; then
  echo "$results"
  echo "an EXCLUDED case passed, skipped or crashed instead of failing" >&2
  exit 1
fi
