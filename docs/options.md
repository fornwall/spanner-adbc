# Configuration options

Set options with `set_option` or constructor options in Rust, the `Adbc*SetOption` functions in C,
or `db_kwargs`, `conn_kwargs` and `adbc_stmt_kwargs` in Python.

- [Database options](#database-options): database path, endpoint and credentials.
- [Connection options](#connection-only-options): transactions.
- [Statement options](#statement-only-options): execution and ingest.
- [Shared options](#shared-options-connection-and-statement): set on a connection as defaults for
  its new statements, or on a single statement.

A new statement copies its connection's shared options, transaction tag and isolation level. Later
changes to the connection don't affect it, except to `adbc.connection.autocommit` and
`adbc.connection.readonly`.

Rules for values:

- Booleans are the strings `true` and `false`. Numbers can be passed as numbers or strings.
  Seconds can be fractional unless the table says otherwise.
- `""` resets a `spanner.*` option to its default, except `spanner.emulator` and
  `spanner.instance_type`. On a statement that is the default below, not the connection's value.
- Invalid values return `InvalidArguments`. Values that ADBC defines but Spanner can't support, such
  as another catalog, return `NotImplemented`, as do unknown options and options set at the wrong
  level.
- Getting an option that isn't set returns its default or `NotFound`.

## Database options

The first connection builds the client that later connections share. Changing a database option
only affects connections created after that.

Open connections can keep failing or hanging after the network silently drops them, the database is
recreated or a token refresh is refused. Replace them: at most 30 seconds later, new connections
work again.

| Option | Values | Default | Effect |
| --- | --- | --- | --- |
| `uri` | `spanner://` URI | required | Database path, optionally with an endpoint and options; see [connection URIs](#connection-uris). |
| `spanner.endpoint` | gRPC endpoint URL | production endpoint | `https://` uses TLS. Any other scheme, or a bare `host:port`, is plaintext. |
| `spanner.emulator` | boolean | `false` | Connects to an emulator at `spanner.endpoint` or `SPANNER_EMULATOR_HOST`; see [emulator](#emulator). |
| `spanner.instance_type` | `cloud`, `omni` | `cloud` | `omni` selects Spanner Omni, which needs `spanner.endpoint` and [connects anonymously](#anonymous-connections) by default. |
| `spanner.auth.keyfile` | file path | ADC | Credential JSON file; see [authentication](#authentication). |
| `spanner.auth.keyfile_json` | JSON | ADC | Inline credential JSON, used instead of `keyfile` if both are set. Can't be read back or set in a URI. |
| `spanner.auth.access_token` | OAuth access token | ADC | Sent as is, without a `Bearer ` prefix, and never refreshed. Can't be combined with a keyfile, inline JSON or impersonation, read back, or set in a URI. |
| `spanner.auth.impersonate.target_principal` | service account email | unset | Impersonates this account, with the keyfile or ADC as source credentials. |
| `spanner.auth.impersonate.delegates` | comma-separated emails or unique IDs | none | Delegation chain from the source credentials to the target. |
| `spanner.auth.impersonate.scopes` | comma-separated OAuth scopes | `cloud-platform` | Scopes of the impersonated token. |
| `spanner.auth.impersonate.lifetime` | whole seconds, `1` to `43200` | `3600` | Lifetime of the impersonated token. Above `3600`, the target must be allowed by the organization policy `constraints/iam.allowServiceAccountCredentialLifetimeExtension`. |
| `spanner.auth.quota_project` | project ID | from the credentials | Project charged for quota. Needs `serviceusage.services.use` on it. With ADC, `GOOGLE_CLOUD_QUOTA_PROJECT` takes precedence. |
| `spanner.rpc.timeout_seconds.connect` | seconds, `0` for no limit | `30` | Deadline for building the client; see [connect timeout](#connect-timeout). |

### Emulator

`SPANNER_EMULATOR_HOST` replaces every endpoint, including Omni's, and turns on emulator mode. Set
it to the emulator's gRPC port, normally `localhost:9010`. It is read when the client is built.

In emulator mode the driver sends no credentials. To avoid silently dropping credentials you
configured, connecting fails with `InvalidState` if a keyfile, inline JSON, access token,
impersonation target or quota project is set.

### Authentication

By default the driver uses
[Application Default Credentials](https://docs.cloud.google.com/docs/authentication/application-default-credentials)
(ADC). For local development, create them with `gcloud auth application-default login`. Logging in
with `gcloud auth login` doesn't create them.

- `keyfile` and `keyfile_json` accept `service_account`, `authorized_user`,
  `impersonated_service_account` and `external_account` (workload or workforce identity federation)
  JSON. Executable credential sources need `GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES=1`. They start
  with `SIGPIPE` blocked, so writing to a closed pipe returns an error instead of ending the program.
- To impersonate a service account, the source identity needs
  `roles/iam.serviceAccountTokenCreator` on the target. With delegates, it needs that role on the
  first delegate, each delegate on the next, and the last on the target.
- All tokens except `access_token` are refreshed automatically. To replace an access token, set the
  option again and create a new connection; existing connections keep the old token.
- For an `external_account` found through ADC, the `quota_project_id` in its JSON is ignored. Use
  `spanner.auth.quota_project` or `GOOGLE_CLOUD_QUOTA_PROJECT`.
- Credentials that can't be read or parsed fail with `InvalidArguments`, and tokens that can't be
  fetched or are rejected with `Unauthenticated`.

### Anonymous connections

Omni and plaintext endpoints connect anonymously unless a keyfile, inline JSON, access token or
impersonation target is set. They never use ADC, so your Google credentials aren't sent to another
host by accident. A quota project without one of those options fails with `InvalidState`.

Explicit credentials are always sent, unencrypted if the endpoint is plaintext. Use `https://`
unless the host is local or on a trusted network.

### Connection URIs

```text
spanner:///projects/<p>/instances/<i>/databases/<d>?spanner.emulator=true
spanner://localhost:9010/projects/<p>/instances/<i>/databases/<d>
```

- A `host:port` sets `spanner.endpoint` to that plaintext address. Without one, use three slashes.
- The query can set any database option except `uri`, `spanner.auth.keyfile_json` and
  `spanner.auth.access_token`, because URIs are often logged. Other keys, fragments and
  `user:password@host` are rejected.
- Path segments and values are percent-decoded, and `+` stays a plus.
- Of the URI and a separately set option, the one set last wins.

### Connect timeout

The deadline covers credentials, connecting and creating a session, including retries. When it
expires, creating the connection returns `Timeout`, or `Unauthenticated` if fetching a token kept
failing, for example because ADC found none. The next connection tries again.

Connecting can't be cancelled, and Python handles Ctrl+C only when the call returns. Connections
created at the same time wait for the first to build the client, and fail with it.

## Connection-only options

| Option | Values | Default | Effect |
| --- | --- | --- | --- |
| `adbc.connection.autocommit` | boolean | `true` | `false` starts [manual transactions](transactions.md#manual-transactions). Setting it back to `true` commits pending work. |
| `adbc.connection.readonly` | boolean | `false` | Rejects DML, DDL, ingest and commits of buffered writes with `InvalidState`. |
| `adbc.connection.transaction.isolation_level` | ADBC isolation constant | `adbc.connection.transaction.isolation.default` | [Isolation](transactions.md#isolation-and-locking) of read/write transactions. |
| `spanner.transaction.tag` | string | unset | Tag for write transactions and BatchWrite. Statements inherit it but can't set it. |
| `adbc.connection.catalog` | the database ID | the database ID | Can't be changed; see [catalogs](adbc.md#catalogs). |
| `adbc.connection.db_schema` | `""` | `""` | Can't be changed; see [catalogs](adbc.md#catalogs). |

## Shared options (connection and statement)

| Option | Values | Default | Effect |
| --- | --- | --- | --- |
| `spanner.read.staleness` | see [stale reads](#stale-reads) | strong read | Timestamp bound for queries and metadata reads. |
| `spanner.max_timestamp_precision` | `nanoseconds_error_on_overflow`, `microseconds` | `nanoseconds_error_on_overflow` | Unit and range of Arrow timestamps in results; see [timestamp precision](#timestamp-precision). |
| `spanner.request.priority` | `low`, `medium`, `high` | `high` | Priority of queries, DML, commits, BatchWrite and the driver's metadata reads. |
| `spanner.request.tag` | string | unset | Tag for queries and DML. |
| `spanner.directed_read` | see [directed reads](#directed-reads) | Spanner chooses | Replicas for queries and the driver's metadata reads. |
| `spanner.query.optimizer_version` | version or `latest` | database default | Query optimizer version. |
| `spanner.query.optimizer_statistics_package` | package name | database default | Query optimizer statistics package. |
| `spanner.commit.max_delay` | duration from `0` to `500ms` | unset | Extra delay Spanner may add to batch commits together. Takes the units of [stale reads](#stale-reads). |
| `spanner.commit_stats` | boolean | `false` | Requests the mutation count of each commit. |
| `spanner.commit_stats.mutation_count` | read-only | unset | Mutation count of the last commit with `spanner.commit_stats` on. Read it from the connection for manual commits, and from the statement for autocommit DML and ingest, which reports its last chunk. |
| `spanner.transaction.exclude_from_change_streams` | boolean | `false` | Hides writes from change streams that have `allow_txn_exclusion=true`. |
| `spanner.rpc.timeout_seconds.query` | seconds, `0` for no limit | no limit | Deadline for starting a query; see [timeouts](#rpc-timeouts). |
| `spanner.rpc.timeout_seconds.update` | seconds, `0` for no limit | no limit | Deadline for each write or DDL operation; see [timeouts](#rpc-timeouts). |
| `spanner.rpc.timeout_seconds.fetch` | seconds, `0` for no limit | no limit | Deadline for each later chunk of a result; see [timeouts](#rpc-timeouts). |
| `spanner.retry.max_attempts` | integer from `1` | see [retry tuning](#retry-tuning) | Attempts per request, including the first. `1` disables retries. |
| `spanner.retry.max_elapsed_seconds` | seconds above `0` | no limit | Time limit for retrying DML and commits; see [retry tuning](#retry-tuning). |
| `spanner.retry.backoff.initial_seconds` | seconds above `0` | `1` | First retry delay, clamped to between 1 ms and the maximum delay. |
| `spanner.retry.backoff.max_seconds` | seconds above `0` | `60` | Longest retry delay, clamped to between 1 second and 24 hours. |
| `spanner.retry.backoff.multiplier` | number above `0` | `2` | Growth of the delay per retry, clamped to between 1 and 32. |

## Statement-only options

| Option | Values | Default | Effect |
| --- | --- | --- | --- |
| `spanner.rows_per_batch` | integer from `1` | `8192` | Maximum rows per Arrow batch. A batch also ends at about 32 MiB of data. |
| `spanner.data_boost` | boolean | `false` | Runs [partitioned queries](adbc.md#partitioned-queries) on [Data Boost](https://docs.cloud.google.com/spanner/docs/databoost/databoost-overview). Not available on Omni. |
| `adbc.statement.bind_by_name` | boolean | `false` | Matches bound columns to [parameters](adbc.md#parameters) by name instead of by position. |
| `adbc.statement.exec.incremental` | `false` | `false` | Not supported. |
| `adbc.ingest.target_table` | table name | unset | Table for [bulk ingest](adbc.md#bulk-ingest). Setting it clears the SQL, and setting SQL clears the three target options. |
| `adbc.ingest.target_db_schema` | schema name | `""`, the default schema | Schema of the target table. |
| `adbc.ingest.target_catalog` | the database ID | the database ID | Can't be another database. |
| `adbc.ingest.temporary` | `false` | `false` | Not supported. |
| `adbc.ingest.mode` | `create`, `append`, `create_append`, `replace`, alone or after `adbc.ingest.mode.` | `create` | `create` needs the table to be absent, `append` needs it to exist and `create_append` creates it if absent. `replace` drops and recreates it. |
| `spanner.ingest.batch_write` | boolean | `false` | Ingests with [BatchWrite](#batchwrite-and-partitioned-dml). Ignored in manual transactions. |
| `spanner.dml.partitioned` | boolean | `false` | Runs DML as [partitioned DML](#batchwrite-and-partitioned-dml). |

### BatchWrite and partitioned DML

Neither is atomic, and both ignore the commit delay and commit statistics.

- BatchWrite commits every row on its own, so a failed ingest can leave any of its rows behind.
  Spanner can also apply a row more than once, which adds duplicates to tables with generated keys,
  such as those the driver creates. Request tags don't apply.
- [Partitioned DML](https://docs.cloud.google.com/spanner/docs/dml-partitioned) runs one large
  `UPDATE` or `DELETE` in partitions that commit separately and can run more than once, so the
  statement must be idempotent. The reported row count is a lower bound. It needs autocommit, at
  most one row of parameters and no `THEN RETURN`. The transaction tag and isolation level don't
  apply.

## Stale reads

| `spanner.read.staleness` | Reads at |
| --- | --- |
| `exact:<duration>` | Exactly that long ago. |
| `max:<duration>` | A timestamp Spanner picks, at most that long ago. |
| `read:<timestamp>`, or only the timestamp | That RFC 3339 timestamp. |
| `min:<timestamp>` | That timestamp or a later one that Spanner picks. |

Durations are numbers in seconds, or with a unit: `h`, `m`, `s`, `ms`, `us` or `ns`. Examples:
`exact:2.5s`, `max:1m`, `read:2026-07-07T00:00:00Z`.

Spanner only accepts `max:` and `min:` for a single request. In manual transactions, with several
bound rows, in `execute_partitions` and in some metadata reads, the driver uses the oldest timestamp
they allow: `max:` becomes `exact:` and `min:` becomes `read:`.

## Directed reads

```text
<mode> [ ":" <selection> ("," <selection>)* ] [ ";auto_failover_disabled" ]
```

- The mode is `include`, for replicas in order of preference, or `exclude`, for replicas to avoid.
- A selection is `location`, `location:type` or `:type`, where the type is `read_write`,
  `read_only` or `any`.
- `;auto_failover_disabled` stops Spanner from falling back to other replicas. It needs `include`,
  which can then omit the selections.

Examples: `include:us-east1`, `include:us-east1:read_only,us-east4:read_write`,
`include::read_only`, `exclude:us-central1`, `include:us-east1;auto_failover_disabled`. See
[directed reads](https://docs.cloud.google.com/spanner/docs/directed-reads).

## Timestamp precision

Spanner timestamps cover the years 1 to 9999, but Arrow nanosecond timestamps only about 1677 to
2262. `spanner.max_timestamp_precision` chooses between:

- `nanoseconds_error_on_overflow`: `Timestamp(Nanosecond, "UTC")`. A value outside its range fails
  with `InvalidData`, naming the column. If `THEN RETURN` returned it, the DML is rolled back.
- `microseconds`: `Timestamp(Microsecond, "UTC")`, which covers Spanner's whole range. Finer digits
  are rounded down.

It applies to results and metadata schemas, not to bound values, which keep their own unit.

## RPC timeouts

Each deadline includes the client's retries. When it expires, the call returns `Timeout`, and
[a write may still have been applied](transactions.md#failed-and-interrupted-writes).

| Option | Covers |
| --- | --- |
| `spanner.rpc.timeout_seconds.query` | A query up to its first chunk, planning, partitioning and metadata reads. |
| `spanner.rpc.timeout_seconds.fetch` | Each later chunk. The limit restarts for every chunk, so nothing bounds the total time to read a result. |
| `spanner.rpc.timeout_seconds.update` | A DML transaction with its reruns, a manual commit, each table lookup and each chunk of an ingest, or DDL until it finishes. |

Without an `update` timeout, the driver waits for DDL as long as it takes. It outlasts lost
connections, but gives up if it can't submit the schema change within 10 attempts or an hour, or if
Spanner then doesn't answer for 24 hours. It also stops when Spanner or a proxy refuses to report the
progress, for example because the access token has expired. A submitted schema change keeps running
after that.

## Retry tuning

`spanner.retry.*` limits how requests are retried after transient errors, except when connecting or
running DDL.

| Limit set | DML and commits | Queries, `THEN RETURN` and BatchWrite |
| --- | --- | --- |
| None | No limit | 10 attempts |
| `max_attempts` | That many attempts | That many attempts |
| `max_elapsed_seconds` | That much time | No limit |

The attempts of a query count over its whole stream, however many rows arrive in between. Raise
`max_attempts` for a query that runs for hours.

Partitioned DML and partitioning a query begin with requests that are retried without limit,
whatever these options say. Use the [timeouts](#rpc-timeouts) to limit them, and the time spent on
the second group. The timeouts are also the only limit on rerunning transactions that Spanner
aborts.
