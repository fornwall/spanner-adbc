# Benchmarks

These scripts time reads through this driver on the Spanner emulator. Their numbers say little about
throughput on Cloud Spanner.

| Script | Measures | Settings |
| --- | --- | --- |
| `benchmark_polars.py` | Reading into Polars, compared with the official `google-cloud-spanner` client | `--rows`, `--repeat`, `--batch` |
| `profile_stages.py` | Execution, fetching, DataFrame construction and aggregation, for several batch sizes | `PROFILE_ROWS` |
| `perf_read.py` | Repeated reads, for recording with `perf` | `PERF_ROWS`, `PERF_LOOPS` |

Run them from the repository root, on Linux, after building the driver like a release:

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install 'adbc-driver-manager[dbapi]' polars google-cloud-spanner
cargo build --release --features strip-logging
cp target/release/libspanner_adbc.so python/spanner_adbc/
PYTHONPATH=python scripts/with-emulator.sh \
  python python/benchmarks/benchmark_polars.py --rows 1000000 --repeat 3
```

To profile, build with frame pointers and record the read loop:

```sh
RUSTFLAGS="-C force-frame-pointers=yes" cargo build --profile profiling --features strip-logging
cp target/profiling/libspanner_adbc.so python/spanner_adbc/
PYTHONPATH=python scripts/with-emulator.sh \
  perf record -F 199 --call-graph fp -o perf.data -- python python/benchmarks/perf_read.py
perf report -i perf.data
```

The recording includes creating the table, so look only at the read loop. The last two scripts take
their settings from environment variables.
