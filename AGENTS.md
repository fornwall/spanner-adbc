# Agent guide

`spanner-adbc` is a Rust ADBC driver for Google Cloud Spanner and Spanner Omni. It returns Arrow
record batches through the `adbc_core` traits and a hand-written C ABI in `src/ffi/`.

Read [CONTRIBUTING.md](CONTRIBUTING.md) before changing code. Its [coding
conventions](CONTRIBUTING.md#coding-conventions) apply to you, and its
[checks](CONTRIBUTING.md#checks) must pass before you push code changes, including the extra ones
for FFI, feature and rustdoc changes.

## Testing

[Testing](docs/testing.md) covers every suite, the backends and the Python setup.

- Run focused tests while editing, and the full checks before pushing.
- Run `cargo build` before tests that load the shared library. Before Python tests, also copy the
  library into `python/spanner_adbc/` again.
- Unit and mock server tests fail while `SPANNER_EMULATOR_HOST` is set. Under
  `scripts/with-emulator.sh`, run only `--test integration --test ffi_lifecycle`.
- Without a backend, integration tests skip, which looks like a pass. Set
  `ADBC_TEST_REQUIRE_TARGET=1` to make them fail.
- Run Cloud Spanner and authentication tests only against a dedicated test database, because they
  modify tables.

## Dependencies

- The Google Cloud crates are [pinned to a git revision](CONTRIBUTING.md#dependency-pins). Find
  their source with `cargo metadata --format-version 1 --locked`. Don't guess checkout hashes or
  rely on API documentation for another revision.
- Don't drop the pin just to use a registry release. When a release has the required APIs, follow
  the [migration checklist](CONTRIBUTING.md#registry-migration-checklist).

## Releases

Only release when asked, and use `cargo-release` as described in
[Releasing](CONTRIBUTING.md#releasing). Never bump versions or create release tags by hand.

Keep this file under 100 lines. Link to detailed docs instead of copying them.
