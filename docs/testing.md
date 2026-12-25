# Testing

Run commands from the repository root. Tests that need a Spanner backend or the shared library skip
without one. Set `ADBC_TEST_REQUIRE_TARGET=1`, as CI does, to make them fail instead.

| Suite | Command |
| --- | --- |
| Unit, mock server and doc tests | `cargo test` |
| [Integration](#backends), emulator | `scripts/with-emulator.sh cargo test --test integration --test ffi_lifecycle` |
| [Integration](#backends), Omni | `scripts/with-omni.sh cargo test --test integration --test ffi_lifecycle` |
| [Python package](#python-package) | `scripts/with-emulator.sh python -m pytest python/tests` |
| Scripts, workflows and pins | `python3 -m unittest discover -s scripts/tests` |
| [ADBC C++ conformance](../adbc-validation/README.md) | `scripts/run-adbc-validation.sh` |
| [Foundry types and features](../foundry-validation/README.md) | `scripts/run-foundry-validation.sh` |
| [Miri](#miri), for the C ABI | See below |
| [Fuzzing](#fuzzing) | `RUSTC_BOOTSTRAP=1 CARGO_PROFILE_RELEASE_LTO=false cargo fuzz run <target>` |
| Value conversion benchmark | `cargo bench --bench conversion` |

Unit and mock server tests fail while `SPANNER_EMULATOR_HOST` is set, because the client then sends
their requests to that host. To time or profile whole queries, use the
[Python benchmark](../python/benchmarks/README.md).

CI runs the test suites on pushes to `main` and on pull requests, on the emulator and on Omni but
never on Cloud Spanner. Fuzzing runs nightly. A new test binary that needs a backend must be added
to [ci.yml](../.github/workflows/ci.yml); a script test fails until it is.

## Backends

Tests use the first of `SPANNER_OMNI_ENDPOINT`, `SPANNER_EMULATOR_HOST` and `SPANNER_GCP_DATABASE`
that is set. Run `cargo build` before tests that load the shared library.

### Emulator

`scripts/with-emulator.sh` needs Docker and curl. It starts an emulator on ports 9010 (gRPC) and
9020 (REST), runs a command and removes the container. If the container name is taken, set
`SPANNER_EMULATOR_CONTAINER` to another.

Only one copy can run at a time, because the tests' admin client expects REST on 9020 when gRPC is
on 9010. To run emulators in parallel, start the containers yourself and set
`SPANNER_EMULATOR_HOST` to a container's Docker network IP and port 9010.

### Omni

`scripts/with-omni.sh` needs Docker. It starts Omni, creates the database the tests use, runs a
command and removes the container. `SPANNER_OMNI_IMAGE` selects another
[release](https://docs.cloud.google.com/spanner-omni/download).

To use your own deployment, create `projects/default/instances/default/databases/adbc-test` in it
and set `SPANNER_OMNI_ENDPOINT`, for example to `http://localhost:15000`. The tests modify the
database.

### Cloud Spanner

The tests connect with Application Default Credentials. They create the database if needed, but not
the instance. They modify tables and leave some behind, so use a dedicated database.

```sh
SPANNER_GCP_DATABASE=my-project.my-instance.my-test-db \
  cargo test --test integration --test ffi_lifecycle -- --nocapture
```

The `auth_end_to_end` tests also need `SPANNER_TEST_KEYFILE`,
`SPANNER_TEST_IMPERSONATE_TARGET_PRINCIPAL` or both. For impersonation, your ADC identity needs
`roles/iam.serviceAccountTokenCreator` on the target, and the target needs access to Spanner.

```sh
SPANNER_GCP_DATABASE=my-project.my-instance.my-test-db \
  SPANNER_TEST_KEYFILE=/path/to/credentials.json \
  cargo test --test integration auth_end_to_end -- --nocapture
```

## Python package

In a Python 3.11+ virtual environment, build the driver, copy it into the package and install it:

```sh
cargo build
cp target/debug/libspanner_adbc.so python/spanner_adbc/
python -m pip install ./python pyarrow pandas polars pytest setuptools google-cloud-spanner
scripts/with-emulator.sh python -m pytest python/tests -v
```

The library is `libspanner_adbc.dylib` on macOS and `spanner_adbc.dll` on Windows. Repeat the first
three steps after changing the driver. The suite also runs the Python README's examples. It works
with the emulator and Omni, not Cloud Spanner.

## Miri

[Miri](https://github.com/rust-lang/miri) finds undefined behavior in the C ABI code that the other
suites don't. CI doesn't run it. It needs a nightly toolchain with the `miri` component:

```sh
MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test --lib -- \
  ffi::handle ffi::error ffi::guard ffi::stream ffi::connection ffi::import --skip forked_child
```

## Fuzzing

Fuzzing needs cargo-fuzz. In the command above, the first variable lets the pinned compiler accept
the unstable flags cargo-fuzz passes. The second turns LTO off, which would strip the coverage
counters from the driver and leave the fuzzer blind. For long runs, also set
`CARGO_PROFILE_RELEASE_OPT_LEVEL=3`, as CI does: the release profile optimizes for size, which can
more than halve a target's speed.

A target is a harness in `fuzz/fuzz_targets/` with a `[[bin]]` entry in `fuzz/Cargo.toml`, which is
where CI finds the targets to run. Its seeds are in `fuzz/seeds/`. The `fuzz` crate is part of the
workspace, but not of the default build and test commands.
