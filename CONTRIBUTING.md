# Contributing

Use the toolchain in `rust-toolchain.toml` and run commands from the repository root. Keep pull
requests focused.

## Checks

Run these before pushing code changes. The last one needs Docker.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build
cargo test
cargo test --lib --features fuzzing
scripts/with-emulator.sh cargo test --test integration --test ffi_lifecycle
```

Some changes need more:

| Change | Also run |
| --- | --- |
| FFI or features | `cargo build --no-default-features`, then `cargo build` to restore the library that tests load |
| Rustdoc | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features` |
| `scripts/`, workflows or dependency pins | `python3 -m unittest discover -s scripts/tests` |

[Testing](docs/testing.md) covers the other suites, which CI runs too, and how to set them up.

## Coding conventions

- Put unit tests in a sibling `src/<module>/tests.rs` file, not inline.
- Comment only what the code can't say: a non-obvious reason, in one or two plain sentences. Don't
  narrate code, restate names or option keys, use em-dashes or bold, or mention review tickets and
  removed code.
- Keep SQL lexing, splitting, quoting and parameter extraction in `src/sql.rs`.
- Reuse the driver's Tokio runtime. The C ABI shares one process-wide driver through
  `shared_driver()` in `src/ffi/database.rs`. Don't create a runtime per call or handle.
- Keep `unsafe` code in `src/ffi/`. The build without default features must have none.
- Define option keys as `pub const OPTION_*` in `src/lib.rs` and use the constants instead of
  string literals. When options change, update [docs/options.md](docs/options.md) and
  `python/spanner_adbc/_options.py`.
- Preserve the [transaction boundaries](docs/transactions.md), such as DDL running immediately and
  before buffered DML.
- The driver's own metadata reads use the priority, replica selection, retries and timeouts of the
  connection or statement, but no request or transaction tags. Tags are for the user's statements.

## Dependency pins

`Cargo.toml` pins the Google Cloud crates to one google-cloud-rust revision, including
`spanner-grpc-mock`, which the mock server tests use and which isn't published. The pin keeps the
driver off crates.io, so the release configuration sets `publish = false`.

`adbc_core`, `adbc_ffi` and `adbc_driver_manager` use one crates.io release. `ARROW_ADBC_TAG` in
`adbc-validation/CMakeLists.txt` is the matching tag: crate version `0.N.x` comes from release `N`.
`src/ffi/abi.rs` transcribes that tag's `adbc.h`. Update them together, and keep the version ranges
of the `arrow-*` crates within `adbc_core`'s. The C ABI needs at least Arrow 60.1.

`scripts/tests/test_pins.py` checks both sets of pins.

### Registry migration checklist

Before moving the Google Cloud crates to crates.io, check that the releases have the APIs the driver
uses, and that `spanner-grpc-mock` is published. Then update these together:

- The dependencies in `Cargo.toml`.
- `allow-git` in `deny.toml`, `publish = false` and `scripts/fetch-google-cloud-rust.sh`, once no git
  dependency is left.
- The notes in [README.md](README.md#rust), this file and [AGENTS.md](AGENTS.md#dependencies).

## Releasing

Versions follow [semantic versioning](https://semver.org/). Before 1.0, minor releases may contain
incompatible changes.

Release with [`cargo-release`](https://github.com/crate-ci/cargo-release), which needs push access to
`main`. Don't bump versions or create release tags by hand.

```sh
cargo release patch            # dry run
cargo release patch --execute  # run the checks, bump the versions, commit, tag and push
```

The tag starts [libraries.yml](.github/workflows/libraries.yml). Once CI and both validation
workflows have passed for the tagged commit, it attaches the shared libraries to a GitHub release
and publishes the wheels to PyPI. PyPI accepts them through trusted publishing from that workflow's
`pypi` environment.
