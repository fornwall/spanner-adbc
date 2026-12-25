# ADBC C++ validation

Runs Apache Arrow ADBC's C++ validation suite against the shared library, loaded through the ADBC
driver manager.

[`run-adbc-validation.sh`](../scripts/run-adbc-validation.sh) builds the driver and the suite and
runs it. The script's header lists its modes. It needs Rust, C and C++20 compilers, CMake 3.20+ and
git. It uses the same [backends](../docs/testing.md#backends) as the integration tests, and starts
an emulator if none is set. A Cloud Spanner database must already exist.

[CMakeLists.txt](CMakeLists.txt) pins arrow-adbc with `ARROW_ADBC_TAG`. Keep it on the release of
the `adbc_*` crates in `Cargo.toml`.

## Exclusions

[`SpannerQuirks`](spanner_validation.cc) declares what the driver supports and rewrites the suite's
SQL to GoogleSQL. A rewrite checks the SQL it expects, so review it if the pin moves and the check
fails.

The script excludes `SqlIngestUInt64`, `SqlIngestDuration` and `SqlIngestInterval`, whose types the
driver can't create a column for. The run fails if any other case fails, or if an excluded case
passes or no longer exists.

These cases skip because of quirks, and nothing reports when they could pass, so review them when
the driver's capabilities change:

- `Transactions` expects DDL to roll back and a transaction to see its own writes. The driver's own
  behavior is tested in [`tests/integration.rs`](../tests/integration.rs).
- `SqlIngestPrimaryKey` expects ordered generated keys.
- `SqlIngestTemporary*` needs temporary tables.

## Sanitizers

| CI mode | Settings | Instruments |
| --- | --- | --- |
| `plain` | | Nothing |
| `asan-ubsan` | `ADBC_VALIDATION_SANITIZE=address,undefined` | C and C++ |
| `rust-asan` | `ADBC_VALIDATION_SANITIZE=address ADBC_VALIDATION_RUST_SANITIZE=address` | Rust and C++ |

`rust-asan` needs the `rust-src` component, clang and clang++. It fails unless ASan reports a
deliberate overflow in Rust code, in the [canary](asan_canary.cc). The TLS library's C and assembly
code isn't instrumented. Leak detection is off in every mode, because the driver's runtime lives as
long as the process.
