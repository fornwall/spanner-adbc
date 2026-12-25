> [!WARNING]
> Experimental: this project is AI-generated and has not yet seen real-world use.

# spanner-adbc

[![CI](https://github.com/fornwall/spanner-adbc/actions/workflows/ci.yml/badge.svg)](https://github.com/fornwall/spanner-adbc/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/spanner-adbc.svg)](https://pypi.org/project/spanner-adbc/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

An [ADBC](https://arrow.apache.org/adbc/) (Arrow Database Connectivity) driver for
[Google Cloud Spanner](https://cloud.google.com/spanner) and Spanner Omni. Query results come
back as Arrow record batches. The driver ships as a [Python package](https://pypi.org/project/spanner-adbc/),
a [shared library](#shared-library) for any ADBC driver manager, and a [Rust crate](#rust).
Only GoogleSQL databases are supported, not the PostgreSQL dialect.

CI tests the driver against the Spanner emulator and Spanner Omni. Cloud Spanner and
authentication tests run locally.

## Quickstart

Install the Python package (Python 3.11+):

```sh
pip install "spanner-adbc[dbapi]"
```

Connect to an existing database using [Application Default Credentials](#authentication):

```python
import spanner_adbc.dbapi as spanner

uri = "spanner:///projects/my-project/instances/my-instance/databases/my-db"
with spanner.connect(uri) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS one")
        print(cur.fetch_arrow_table())
```

The [Python guide](python/README.md) covers parameters, transactions, DataFrames, bulk ingest
and partitioned reads.

## Shared library

Other ADBC clients load the driver as a shared library: `libspanner_adbc.so` on Linux,
`libspanner_adbc.dylib` on macOS or `spanner_adbc.dll` on Windows. The entrypoint is
`AdbcSpannerInit`.

Download it from a [release](https://github.com/fornwall/spanner-adbc/releases), or build it into
`target/release/` with `cargo build-library`. Plain `cargo build --release` gives a larger and
slower library, without link-time optimization and with dependency logging that a loaded library
can't show. To load the driver by name (`driver="spanner"`), set the library paths in
[spanner.toml](spanner.toml) and install the file as a
[driver manifest](https://arrow.apache.org/adbc/current/format/driver_manifests.html).

## Connecting

The database option `uri` selects the database and backend:

| Backend | `uri` |
| --- | --- |
| Cloud Spanner | `spanner:///projects/<p>/instances/<i>/databases/<d>` |
| Emulator | `spanner://localhost:9010/projects/<p>/instances/<i>/databases/<d>?spanner.emulator=true` |
| Spanner Omni | `spanner://localhost:15000/projects/default/instances/default/databases/<d>?spanner.instance_type=omni` |

A `host:port` in the URI connects over plaintext. For TLS, set `spanner.endpoint` to an `https://` URL
instead. If the `SPANNER_EMULATOR_HOST` environment variable is set, every connection goes to that
emulator.

The [option reference](docs/options.md) lists the options for databases, connections and statements.

### Authentication

Cloud Spanner connections use [Application Default Credentials](https://docs.cloud.google.com/docs/authentication/application-default-credentials)
(ADC). For local development, create them with:

```sh
gcloud auth application-default login
```

The `spanner.auth.*` options select a credential JSON file or string, an access token or a service
account to impersonate instead; see [authentication](docs/options.md#authentication).

The emulator connects without credentials. So do Omni and plaintext endpoints, unless you set
credentials explicitly, which a plaintext endpoint sends unencrypted; see
[anonymous connections](docs/options.md#anonymous-connections).

## Features

- Queries that stream Arrow batches, with later batches fetched in the background.
- DML and DDL, alone or in `;`-separated batches, and DML with `THEN RETURN`.
- [Parameters](docs/adbc.md#parameters) bound from Arrow data, by position or by name.
- [Bulk ingest](docs/adbc.md#bulk-ingest) in all four ADBC modes.
- [Manual transactions](docs/transactions.md#manual-transactions) and isolation levels.
- [Partitioned queries](docs/adbc.md#partitioned-queries), optionally on Data Boost.
- [Metadata](docs/adbc.md#metadata), statistics, and the schemas of results and parameters without
  running the query.
- Cancellation, timeouts and retry limits.
- Stale and directed reads, request priorities and tags, partitioned DML and BatchWrite through
  [options](docs/options.md).
- Change streams through SQL: DDL creates them and `READ_<stream>` queries read them.

## Limitations

- A manual transaction either runs queries or buffers writes until commit, so queries can't see
  pending writes. See [transactions](docs/transactions.md#manual-transactions).
- DDL runs immediately, even in a manual transaction, and can't be rolled back.
- A large autocommit ingest commits in chunks, so a failed one can leave rows behind. See
  [bulk ingest](docs/adbc.md#bulk-ingest).
- `bind_stream()` reads all of its input into memory.
- Tables created by ingest have a hidden primary key. To choose the key, create the table yourself.
- Partition descriptors aren't authenticated, so only accept them from trusted sources. See
  [partitioned queries](docs/adbc.md#partitioned-queries).
- The current catalog and schema can't be changed. Use qualified names for named schemas.
- Substrait plans, incremental partitioning and temporary ingest tables aren't supported.

## Type mapping

| Spanner type | Arrow type |
| --- | --- |
| `BOOL` | `Boolean` |
| `INT64` | `Int64` |
| `FLOAT64` / `FLOAT32` | `Float64` / `Float32` |
| `DATE` | `Date32` |
| `TIMESTAMP` | `Timestamp(Nanosecond, "UTC")`, or microseconds by option |
| `NUMERIC` | `Decimal128(38, 9)` |
| `BYTES` | `Binary` |
| `STRING` / `UUID` / `INTERVAL` | `Utf8` |
| `JSON` | `Utf8` with the [`arrow.json`](https://arrow.apache.org/docs/format/CanonicalExtensions.html#json) extension |
| `ARRAY<T>` | `List<T>` |
| `STRUCT<...>` | `Struct<...>`, keeping duplicate and empty field names |
| `ENUM` | `Int64` ordinal; `CAST(... AS STRING)` returns the name |
| `PROTO` | `Binary` serialized bytes; `CAST(... AS STRING)` returns text |

Reading a timestamp outside the years 1677 to 2262 fails unless
[`spanner.max_timestamp_precision`](docs/options.md#timestamp-precision) is `microseconds`.
[Bound types](docs/adbc.md#bound-types) lists what parameters and ingest accept.

## Rust

The crate isn't on crates.io, because it depends on
[a git revision of the Google Cloud crates](CONTRIBUTING.md#dependency-pins). Add it as a git
dependency, with the `adbc_core` release from [Cargo.toml](Cargo.toml). Leave the `strip-logging`
feature off: Cargo would apply it to every crate in your build.

The ADBC traits are synchronous. From async code, use the driver, including reading its results,
inside `tokio::task::spawn_blocking` or on a dedicated thread. A direct call blocks its worker
thread on a multi-thread runtime and panics on a current-thread one.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for checks and releases, and [testing](docs/testing.md)
for the test suites.

## License

[Apache-2.0](LICENSE)
