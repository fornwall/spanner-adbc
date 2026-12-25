# ADBC interface

How the driver maps [ADBC](https://arrow.apache.org/adbc/current/format/specification.html) onto
Spanner. [Options](options.md) and [transactions](transactions.md) have their own pages.

## ADBC support

The driver implements ADBC 1.1.0 and accepts 1.0.0 callers. These parts are not supported:

| Feature | Behavior |
| --- | --- |
| Substrait plans | `set_substrait_plan` returns `NotImplemented`. |
| Incremental partitioning | `adbc.statement.exec.incremental=true` returns `NotImplemented`. |
| Progress reporting | `adbc.statement.exec.progress` and `adbc.statement.exec.max_progress` return `NotFound`. |
| Temporary ingest tables | `adbc.ingest.temporary=true` returns `NotImplemented`. |
| Changing the current catalog or schema | Only the current values are accepted; see [catalogs](#catalogs). |
| `username` and `password` | Return `NotImplemented`; see [authentication](options.md#authentication). |

A process that loads the shared library runs one driver and keeps the library loaded until it
exits. After a `fork()`, databases, connections and statements from the parent fail with
`InvalidState` in the child; create a new database there. Don't fork while another thread connects or
runs its first statement, because the child can then hang, even in `exit()`.

## Execution

`execute()` and `execute_update()` both accept any statement:

| Work | `execute()` | `execute_update()` |
| --- | --- | --- |
| Query | Arrow result stream | Discards the rows; returns `None`. |
| Plain DML | Empty result stream | Affected-row count in autocommit; `None` when buffered. |
| DML with `THEN RETURN` | Returned rows, read into memory before the commit | Discards the rows; returns the affected-row count. |
| DDL | Empty result stream | `None` |
| Bulk ingest | Empty result stream | Ingested-row count in autocommit; `None` when buffered. |

In C, `AdbcStatementExecuteQuery` reports the same count with or without a result stream, and -1
for `None`.

A query's `execute()` returns once the first batch has arrived, and later batches are fetched in
the background. A `;`-separated batch must be all DML, which runs atomically, or all DDL. DML with
`THEN RETURN` must be the only statement and needs autocommit.

Large results that are open but not being read block the connections to Spanner that other queries
share. Once six are open, or three on the emulator, the next `execute()` can hang, or fail with
`Timeout` if a [`query` timeout](options.md#rpc-timeouts) is set. This can happen sooner while other
threads run queries. Read or close some first, or set the environment variable
`SPANNER_NUM_CHANNELS` to at least the number you need.

`prepare()` doesn't contact Spanner, so errors in the SQL appear at execution.

Cancelling stops the current call and the fetching of its results. A commit or schema change that
was under way may still be applied.

## Parameters

Parameters use the GoogleSQL `@name` syntax; there are no `?` placeholders. The first bound column
goes to the first distinct parameter in the SQL, and so on. With `adbc.statement.bind_by_name=true`,
columns go to the parameters with their names instead, ignoring case. The statement runs once per
bound row, so binding zero rows runs nothing, except that DDL ignores bound rows. Each execution
consumes the bound data.

### Bound types

- `UInt8`, `UInt16` and `UInt32` widen to `INT64`, and `Float16` to `FLOAT32`. `FixedSizeBinary`
  maps to `BYTES`. Dictionaries, such as Polars categoricals, bind as their values. `LargeList` and
  `FixedSizeList`, such as embedding vectors, bind as `ARRAY` like `List`.
- `Null` and `List(Null)` take their type from the SQL, such as an insert into an `ARRAY` column,
  `IN UNNEST(@p)` or `CAST(@p AS ARRAY<STRING>)`. Where the SQL gives none, Spanner assumes `INT64`.
- `Date64` values must be whole days. Use a timestamp to keep a time of day.
- `Decimal128` of any scale binds as `NUMERIC`. A value that needs more than 29 integer or 9
  fractional digits fails with `InvalidArguments` instead of being rounded.
- Timestamps of any unit keep their precision. Without a time zone they are taken as UTC.
- Strings with the `arrow.json` extension bind as `JSON`. For other strings, write
  `PARSE_JSON(@p)` in the SQL.
- `ENUM`, `PROTO` and `INTERVAL` have no Arrow type of their own. Bind an `Int64`, `Binary` or
  `Utf8` and cast it in the SQL. `arrow.uuid` values bind as `BYTES`, so a `UUID` column needs the
  text form.
- Other types, such as `UInt64`, `Decimal256`, times, durations, structs and nested lists, are
  rejected.

## Bulk ingest

Set `adbc.ingest.target_table`, pick an [`adbc.ingest.mode`](options.md#statement-only-options) and
bind the rows. Columns are matched by name and accept the [bound types](#bound-types).

- In autocommit mode, rows commit in chunks of at most 20,000 values and about 4 MiB, or less when
  indexes push a chunk over Spanner's mutation limit. An ingest that fits in one chunk is atomic.
  When a later chunk fails, the earlier ones stay committed, and the error says how many rows that
  is.
- In a [manual transaction](transactions.md#manual-transactions), all rows wait for one commit.
- `bind_stream` reads its whole input into memory, so split a larger load into several ingests in
  `append` mode.
- All values are checked before the table is created or replaced and before any row is written.
- A created table has the columns of the Arrow schema, `NOT NULL` for non-nullable fields, and
  Spanner's [hidden `rowid`](https://docs.cloud.google.com/spanner/docs/primary-key-default-value#tables-without-primary-keys)
  as primary key. To choose the key, create the table yourself and use `append`.
- A missing table returns `NotFound`. A table that already exists in `create` mode, or that
  doesn't match the bound columns, returns `AlreadyExists`.
- `BYTES` and `PROTO` columns only take binary data, and other columns take none. NULLs fit any
  column. An append checks this before it writes, unless the role can't query the table, and returns
  `AlreadyExists`.
- Table, schema and column names can't contain a backtick, backslash or control character.

## Metadata

| Method | Result |
| --- | --- |
| `get_info` | Driver and vendor metadata. The vendor version is null: Spanner reports none. |
| `get_objects` | Catalogs, schemas, tables, columns and constraints. The `xdbc_*` fields carry a column's Spanner type, nullability, `DEFAULT` expression and whether it is generated or an identity column. |
| `get_table_schema` | A table's columns, non-nullable for `NOT NULL` ones. A missing table returns `NotFound`. |
| `get_table_types` | `BASE TABLE`, `SYNONYM` and `VIEW`. |
| `get_statistics` | Exact row, distinct and null counts. Scans each matching table in full, even when approximate statistics are requested. |
| `get_parameter_schema` | The SQL's parameters in order, with the types of the bound columns or those Spanner infers. Unknown types are `Null`. |
| `execute_schema` | A query's result schema, without running it. |

### Catalogs

The only catalog is the database ID, `<d>` in `projects/<p>/instances/<i>/databases/<d>`. The
current schema is always `""`, the default schema, so use qualified names for tables in named
schemas. Setting either to another value returns `NotImplemented`.

## Partitioned queries

`execute_partitions` splits a query into descriptors, and `read_partition` runs one of them, on any
connection to the database. Spanner only partitions [some queries](https://docs.cloud.google.com/spanner/docs/reads#read_data_in_parallel),
and picks the size and number of partitions.

- Descriptors contain the SQL and aren't authenticated, and they run with the reading connection's
  credentials. Only accept them from trusted sources.
- The partitions share a snapshot of their own, even in a manual query transaction. In a manual
  write transaction, partitioning fails.
- At most one row of parameters can be bound.
- The reading connection's timeouts, retry settings and `spanner.max_timestamp_precision` apply. Use
  the same precision on both sides, so that the schemas match.

## Errors

Messages start with the gRPC code, as in `Spanner error: NOT_FOUND: Table not found: Singers`. The
code decides the ADBC status:

| gRPC code | ADBC status |
| --- | --- |
| `INVALID_ARGUMENT` | `InvalidArguments` |
| `NOT_FOUND` | `NotFound` |
| `ALREADY_EXISTS` | `Integrity` |
| `FAILED_PRECONDITION` | `InvalidState` |
| `OUT_OF_RANGE` | `InvalidData` |
| `UNAUTHENTICATED` | `Unauthenticated` |
| `PERMISSION_DENIED` | `Unauthorized` |
| `DEADLINE_EXCEEDED` | `Timeout` |
| `CANCELLED` | `Cancelled` |
| `UNAVAILABLE`, `ABORTED`, `RESOURCE_EXHAUSTED`, `DATA_LOSS` | `IO` |
| `UNIMPLEMENTED` | `NotImplemented` |
| `UNKNOWN` | `Unknown` |
| `INTERNAL` | `Internal` |

Constraint violations are `Integrity`, whatever their code: duplicate keys, and NOT NULL, foreign
key, CHECK and interleaving errors, which the driver recognizes by message. Errors without a gRPC
code are `Unauthenticated` for credentials, `Timeout` for the driver's deadlines, `IO` for lost
connections and otherwise `Internal`.

The numeric gRPC code is the error's `vendor_code` in Rust and for ADBC 1.0.0 callers, and the error
detail `spanner.vendor_code` for 1.1.0 callers. `google.rpc.Status` details, such as `RetryInfo`,
become error details named by their lowercased type (`google.rpc.retryinfo`) with ProtoJSON values.
