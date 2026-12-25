# Transactions

Connections start in autocommit mode, except in the Python DBAPI, which starts them in manual
mode as PEP 249 requires. `adbc.connection.autocommit` switches between the two. In autocommit mode,
`commit()` and `rollback()` fail with `InvalidState`.

## Autocommit

- Each query reads its own snapshot. A query bound to several parameter rows uses one snapshot
  for all of them.
- Each DML execution, with all its bound rows or `;`-separated statements, commits atomically before
  the call returns.
- Bulk ingest commits in [chunks](adbc.md#bulk-ingest), so a failed ingest can leave rows behind.
- [BatchWrite and partitioned DML](options.md#batchwrite-and-partitioned-dml) are not atomic
  either.

## Manual transactions

The first query or write decides what a manual transaction holds. Mixing the two fails with
`InvalidState` until `commit()` or `rollback()`.

A query transaction reads one snapshot, taken at the first query's
[staleness bound](options.md#stale-reads). Bounds set on later queries are ignored.

A write transaction buffers DML and ingested rows and applies them atomically at `commit()`,
because the Google Cloud client can't keep a read/write transaction open between calls. So:

- Queries can't see pending writes: there is no read-your-writes.
- Row counts are unknown: `None` in Rust, -1 in C and Python.
- Errors such as a duplicate key come from `commit()`.
- All buffered DML runs before all ingested rows, whatever order they were issued in.
- Everything must fit in one commit of 100 MiB. Spanner also
  [limits](https://docs.cloud.google.com/spanner/quotas) the ingested rows, and each DML statement,
  to 80,000 mutations, including index entries. Use autocommit for large loads.
- `THEN RETURN` and partitioned DML need autocommit.

Turning autocommit back on commits pending work, and statements on other threads wait for that
commit. A statement's own timeout and cancel don't end the wait, but the connection's do. If the
commit fails, the connection stays in manual mode.

## DDL

DDL runs immediately in both modes, including when ingest creates or replaces a table. In a manual
transaction it runs before the DML that is already buffered, and `rollback()` can't undo it. If a
`;`-separated batch of DDL fails, its earlier statements can stay applied.

## Failed and interrupted writes

A failed `commit()` keeps the buffered work, so you can commit it again or roll it back.

A write that timed out, was cancelled, lost its connection or failed with `UNKNOWN` or `INTERNAL`
may still have been applied, and the error says so. Running or committing it again could apply it
twice, so check the data first. `rollback()` discards the buffer of a manual transaction.

DDL can also take effect after a timeout, a cancel or any other error that says so. Check the schema
before running it again.

DML that is cancelled or times out during its transaction's first request can hold its locks until
Spanner aborts the idle transaction, normally after about 10 seconds. The client doesn't know the
transaction's ID yet, so it can't roll it back.

## Isolation and locking

`adbc.connection.transaction.isolation_level` applies to read/write transactions. Queries use
`spanner.read.staleness` instead, and partitioned DML and commits with only ingested rows ignore
it. Values start with `adbc.connection.transaction.isolation.`:

| Suffix | Spanner level | Default read lock mode |
| --- | --- | --- |
| `default`, `serializable`, `linearizable` | `SERIALIZABLE` | Pessimistic |
| `repeatable_read`, `snapshot`, `read_committed`, `read_uncommitted` | `REPEATABLE_READ` | Optimistic |

`REPEATABLE_READ` is snapshot isolation. It permits write skew when a statement reads rows it
doesn't write, even in a single autocommit statement. See
[isolation levels](https://docs.cloud.google.com/spanner/docs/isolation-levels).
