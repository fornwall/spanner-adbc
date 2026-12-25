# Benchmark

`read.py` times reading a table into Polars from the Spanner emulator, with this driver and with the
official `google-cloud-spanner` client. The emulator needs most of that time, so the numbers say
little about throughput on Cloud Spanner.

Run it from the repository root, on Linux, after building the driver like a release:

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install 'adbc-driver-manager[dbapi]' polars google-cloud-spanner
cargo build --release --features strip-logging
cp target/release/libspanner_adbc.so python/spanner_adbc/
PYTHONPATH=python scripts/with-emulator.sh \
  python python/benchmarks/read.py --rows 1000000 --rows-per-batch 8192 65536
```

To profile the driver, build it with symbols and frame pointers. The recording also contains the
ingest that fills the table.

```sh
RUSTFLAGS="-C force-frame-pointers=yes" cargo build --profile profiling --features strip-logging
cp target/profiling/libspanner_adbc.so python/spanner_adbc/
PYTHONPATH=python scripts/with-emulator.sh \
  perf record -F 199 --call-graph fp -- python python/benchmarks/read.py --adbc-only --repeat 20
perf report
```
