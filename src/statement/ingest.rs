//! Bulk ingest: `adbc.ingest.*` option parsing, create/replace table DDL, and the mutation write
//! paths (chunked write-only commits, or non-atomic BatchWrite).

use adbc_core::error::{Error, Result, Status};
use adbc_core::options::{IngestMode, OptionStatement, OptionValue};
use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use google_cloud_spanner::model::execute_sql_request::QueryMode;
use google_cloud_spanner::mutation::{Mutation, MutationGroup};

use super::{SpannerStatement, string_option};
use crate::bind;
use crate::connection::{TxnKind, lock_txn, write_mutations_txn};
use crate::conversion::TimestampPrecision;
use crate::error::{
    annotate, commit_outcome_unknown, err, from_spanner, from_status_parts, invalid_argument,
    invalid_state, is_mutation_limit_exceeded, unsupported,
};
use crate::metadata::{metadata_sql_builder, query_single_use, table_columns_query};

impl SpannerStatement {
    /// DDL to run before an ingest, which is none for append.
    ///
    /// `create` (the default) fails if the table exists, `create_append` creates it if absent, and
    /// `replace` drops any existing table first. Columns come from the bound data's schema.
    fn build_ingest_table_ddl(&self, table: &str, schema: &Schema) -> Result<Vec<String>> {
        let db_schema = self.target_db_schema.as_deref();
        let create =
            |if_not_exists| bind::create_table_sql(table, db_schema, schema, if_not_exists);
        Ok(match self.ingest_mode {
            IngestMode::Append => Vec::new(),
            IngestMode::Create => vec![create(false)?],
            IngestMode::CreateAppend => vec![create(true)?],
            IngestMode::Replace => {
                let target = crate::sql::qualified_table(db_schema, table)?;
                vec![format!("DROP TABLE IF EXISTS {target}"), create(false)?]
            }
        })
    }

    /// The schema and name of the ingest's table. Like a mutation, take `schema.name` for a table
    /// in a named schema.
    fn ingest_target<'a>(&'a self, table: &'a str) -> (&'a str, &'a str) {
        match self.target_db_schema.as_deref() {
            None | Some("") => table.split_once('.').unwrap_or(("", table)),
            Some(db_schema) => (db_schema, table),
        }
    }

    /// Whether the ingest's table exists, read strongly as writes see it.
    fn ingest_table_exists(&self, table: &str) -> Result<bool> {
        let (db_schema, name) = self.ingest_target(table);
        let lookup = table_columns_query(&self.config, db_schema, name);
        let precision = TimestampPrecision::default();
        let found =
            self.block_on_update(|| query_single_use(&self.client, None, lookup, precision))?;
        Ok(found.num_rows() > 0)
    }

    /// Map a failed `append` or `create_append` onto the statuses ADBC requires: `NotFound` for a
    /// missing table, `AlreadyExists` for a schema mismatch. `create_append` guarantees the table
    /// exists, so only the mismatch applies to it.
    ///
    /// A constraint violation (`Integrity`, such as a duplicate primary key) only gets the table
    /// name added. Operational failures keep their original status and details.
    fn remap_ingest_append_error(&self, table: &str, error: Error) -> Error {
        match error.status {
            // The rows conflict with the table's data or constraints, not its schema. Skip the
            // probe, whose "incompatible schema" message would misreport it, and keep the vendor
            // code and details.
            Status::Integrity => {
                return annotate(error, |message| {
                    format!("bulk ingest append into table {table:?} failed: {message}")
                });
            }
            Status::InvalidArguments | Status::InvalidData | Status::NotFound => {}
            // Table existence says nothing about an authorization, cancellation, timeout, quota
            // or transport failure, and probing could delay cancellation.
            _ => return error,
        }
        match self.ingest_table_exists(table) {
            Ok(true) => err(
                format!(
                    "bulk ingest append into table {table:?} failed: the bound data is \
                     incompatible with the existing table's schema ({})",
                    error.message
                ),
                Status::AlreadyExists,
            ),
            Ok(false) => err(
                format!(
                    "bulk ingest append target table {table:?} not found ({})",
                    error.message
                ),
                Status::NotFound,
            ),
            Err(_) => error,
        }
    }

    /// Ingest the bound rows into `table` in the configured mode. The create/replace modes first
    /// create a keyless table from the data's schema. Returns the row count, or `None` when the
    /// rows were buffered in a manual transaction.
    ///
    /// An ingest that fits in one chunk is atomic. Larger ones commit chunk by chunk, so a failure
    /// leaves earlier chunks committed; the error reports how many rows.
    pub(super) fn run_ingest(&self, table: &str) -> Result<Option<i64>> {
        let Some(schema) = self.bound.first().map(RecordBatch::schema_ref) else {
            return Err(invalid_state("cannot ingest: no data has been bound"));
        };
        if self.config.is_read_only() {
            return Err(invalid_state("cannot ingest: the connection is read-only"));
        }
        // Check the transaction kind before the DDL, which runs immediately and would otherwise
        // create or drop the table before the ingest is rejected. The check is repeated under the
        // lock at buffer time; holding the connection-wide lock across the admin RPC instead
        // would stall the connection for seconds.
        lock_txn(&self.txn).check_kind_allowed(TxnKind::Dml)?;
        self.check_ingest_names(table, schema)?;
        let ddl = self.build_ingest_table_ddl(table, schema)?;
        // A bad value must fail before anything is written: DDL can't be rolled back, `replace`
        // drops the old table, and a chunked autocommit ingest would leave earlier chunks
        // committed.
        for batch in &self.bound {
            bind::check_ingest_values(batch)?;
        }
        if !ddl.is_empty() {
            self.run_ddl(ddl)
                .map_err(|error| self.remap_ingest_ddl_error(table, error))?;
        }
        if !matches!(
            self.ingest_mode,
            IngestMode::Append | IngestMode::CreateAppend
        ) {
            // The DDL just created the table from this schema.
            return self.run_ingest_mutations(table);
        }
        self.check_append_target(table, schema)?;
        self.run_ingest_mutations(table)
            .map_err(|error| self.remap_ingest_append_error(table, error))
    }

    /// Reject names Spanner can never accept with `InvalidArguments` in every mode. The create
    /// modes would catch them while building DDL; `append` would send them in mutations and get
    /// back a missing-table or missing-column error.
    fn check_ingest_names(&self, table: &str, schema: &Schema) -> Result<()> {
        crate::sql::qualified_table(self.target_db_schema.as_deref(), table)?;
        for field in schema.fields() {
            crate::sql::quote_ident(field.name())
                .map_err(|e| annotate(e, |m| format!("ingest column {:?}: {m}", field.name())))?;
        }
        Ok(())
    }

    /// Map a failed `create`-mode DDL onto `AlreadyExists`, as ADBC requires, when the table
    /// exists. Spanner reports it as a generic schema error ("Duplicate name in schema"), so
    /// confirm with a probe. If the table is absent or the probe fails, the DDL error stands.
    ///
    /// In `replace` mode, explain Spanner's refusal to drop a table that other schema objects
    /// depend on.
    fn remap_ingest_ddl_error(&self, table: &str, error: Error) -> Error {
        match self.ingest_mode {
            IngestMode::Replace
                if error.status == Status::InvalidState
                    && error
                        .message
                        .to_ascii_lowercase()
                        .contains("cannot drop table") =>
            {
                annotate(error, |message| {
                    format!(
                        "bulk ingest replace of table {table:?} failed: {message} Replace mode \
                         drops and recreates only the table, so first drop the indexes, \
                         interleaved tables, foreign keys or views that depend on it, or ingest \
                         with mode append"
                    )
                })
            }
            // `Integrity` covers a backend reporting the table as gRPC ALREADY_EXISTS.
            IngestMode::Create
                if matches!(
                    error.status,
                    Status::InvalidArguments
                        | Status::InvalidState
                        | Status::NotFound
                        | Status::AlreadyExists
                        | Status::Integrity
                ) =>
            {
                match self.ingest_table_exists(table) {
                    Ok(true) => err(
                        format!(
                            "bulk ingest create target table {table:?} already exists ({})",
                            error.message
                        ),
                        Status::AlreadyExists,
                    ),
                    Ok(false) | Err(_) => error,
                }
            }
            _ => error,
        }
    }

    /// Write the bound rows as insert mutations, which skip per-row SQL parsing and planning but
    /// keep `INSERT` semantics: a duplicate primary key fails with `ALREADY_EXISTS`.
    ///
    /// In a manual transaction the mutations are buffered for the commit, which applies them after
    /// the transaction's DML. All are built before any is buffered, so a conversion failure leaves
    /// the buffer unchanged. Manual ingests are not chunked; an oversized one fails at commit.
    ///
    /// In autocommit mode each chunk commits in its own write-only transaction, because Spanner
    /// limits a commit to about 80,000 mutations (roughly rows times columns, plus index entries)
    /// and 100 MB. An ingest that fits one chunk stays atomic. A chunk that still exceeds the
    /// mutation limit is split; see [`write_chunk`](Self::write_chunk).
    fn run_ingest_mutations(&self, table: &str) -> Result<Option<i64>> {
        let target = bind::mutation_table(self.target_db_schema.as_deref(), table);
        if !lock_txn(&self.txn).autocommit() {
            // Build outside the connection-wide txn lock, since it is O(rows).
            let mutations = insert_mutations(&target, rows_of(&self.bound))?;
            let mut txn = lock_txn(&self.txn);
            if !txn.autocommit() {
                // This re-checks the kind, which a concurrent statement may have fixed meanwhile.
                txn.buffer(Vec::new(), mutations)?;
                return Ok(None);
            }
            // Autocommit was enabled (committing the manual transaction) while building; fall
            // through to the autocommit path.
        }
        let mut total = 0_i64;
        for_each_chunk(&self.bound, &target, |rows, mutations| {
            total += if self.ingest_batch_write {
                // BatchWrite applies each row's group independently, so the per-commit mutation
                // limit, and the split that works around it, don't apply.
                self.batch_write_chunk(mutations, total)?
            } else {
                self.write_chunk(&target, rows, mutations, total)?
            };
            Ok(())
        })?;
        Ok(Some(total))
    }

    /// Check that the rows fit the table of an `append` or `create_append` before writing any:
    /// `NotFound` if there is no such table, `AlreadyExists` if it lacks a bound column or a column
    /// would store something else than was bound. If the table can't be queried, for example by a
    /// role that may only insert, the ingest proceeds.
    ///
    /// Mutations carry no types, and bytes are base64 text in them. Spanner would store that text
    /// in a `STRING` column, and decode strings and integers for a `BYTES` one. It rejects or
    /// converts other mismatches itself.
    fn check_append_target(&self, table: &str, schema: &Schema) -> Result<()> {
        let target = match self.append_target_schema(table, schema) {
            Ok(target) => target,
            Err(mut error) => {
                // The rest quotes the plan's query, which the caller never wrote.
                if let Some(end) = error.message.find(" [at ") {
                    error.message.truncate(end);
                }
                let error = self.remap_ingest_append_error(table, error);
                return match error.status {
                    Status::NotFound
                    | Status::AlreadyExists
                    | Status::Cancelled
                    | Status::Timeout => Err(error),
                    _ => Ok(()),
                };
            }
        };
        for (i, (bound, column)) in schema.fields().iter().zip(target.fields()).enumerate() {
            let rule = match (
                bind::holds_binary(bound.data_type()),
                bind::holds_binary(column.data_type()),
            ) {
                (Some(true), Some(false)) => "binary data only goes into BYTES and PROTO columns",
                (Some(false), Some(true)) => "BYTES and PROTO columns only take binary data",
                _ => continue,
            };
            // NULLs fit any column. pandas often types a column without values as floats.
            let mut columns = self.bound.iter().map(|batch| batch.column(i));
            if columns.all(|column| column.logical_null_count() == column.len()) {
                continue;
            }
            return Err(err(
                format!(
                    "bulk ingest append into table {table:?} failed: the bound data is \
                     incompatible with the existing table's schema: column {:?} is bound as {}, \
                     but {rule}",
                    bound.name(),
                    bound.data_type()
                ),
                Status::AlreadyExists,
            ));
        }
        Ok(())
    }

    /// The columns of `table` that `schema` names, with the types they read back as.
    fn append_target_schema(&self, table: &str, schema: &Schema) -> Result<SchemaRef> {
        let (db_schema, name) = self.ingest_target(table);
        let mut sql = "SELECT ".to_string();
        for field in schema.fields() {
            // Unqualified, a column named like its table would mean the whole row.
            sql += &format!("target.{}, ", crate::sql::quote_ident(field.name())?);
        }
        // The constant keeps the query valid for rows without columns.
        let table = crate::sql::qualified_table(Some(db_schema), name)?;
        sql += &format!("1 FROM {table} AS target");
        let plan = metadata_sql_builder(&self.config, sql)
            .set_query_mode(QueryMode::Plan)
            .build();
        let precision = TimestampPrecision::default();
        // Bounded as a write, so that the update timeout covers a whole append.
        let planned =
            self.block_on_update(|| query_single_use(&self.client, None, plan, precision))?;
        Ok(planned.schema())
    }

    /// Commit the `mutations` of `rows` in one write-only transaction. If Spanner rejects it for too
    /// many mutations, build and commit each half of the rows instead. Returns the number of rows
    /// written.
    ///
    /// Chunks are sized by rows times columns, but the commit also counts secondary-index entries
    /// the driver can't see, so an indexed table can still exceed the limit. Other errors, and a
    /// single row that is still too large, propagate. A split chunk is not atomic; `prior_total`
    /// counts the rows committed before this one, for the error if it fails.
    fn write_chunk(
        &self,
        target: &str,
        rows: &[BoundRow<'_>],
        mutations: Vec<Mutation>,
        prior_total: i64,
    ) -> Result<i64> {
        // Write-only transactions have replay protection, so internal retries on `ABORTED` still
        // apply the mutations once.
        match write_mutations_txn(
            &self.runtime,
            &self.client,
            &self.cancel.current(),
            &self.config,
            &mut mutations.into_iter(),
        ) {
            // A commit reports no row count, but each insert mutation is one row.
            Ok(()) => Ok(rows.len() as i64),
            Err(error) if rows.len() > 1 && is_mutation_limit_exceeded(&error) => {
                let (left, right) = rows.split_at(rows.len() / 2);
                let mut written = 0;
                for half in [left, right] {
                    let mutations = insert_mutations(target, half.iter().copied())?;
                    written += self.write_chunk(target, half, mutations, prior_total + written)?;
                }
                Ok(written)
            }
            Err(error) => Err(note_rows_already_committed(error, prior_total)),
        }
    }

    /// Apply one mutation group per row through the non-atomic BatchWrite RPC. Keep draining after
    /// a group fails to count every confirmed write. Errors are annotated outside the
    /// cancellation/timeout boundary so interrupted streams also report confirmed rows.
    fn batch_write_chunk(&self, mutations: Vec<Mutation>, prior_total: i64) -> Result<i64> {
        let groups: Vec<MutationGroup> = mutations
            .into_iter()
            .map(|m| MutationGroup::new(vec![m]))
            .collect();
        let transaction = self
            .config
            .retry
            .apply_to_batch_write(
                self.config
                    .request
                    .apply_to_batch_write(self.client.batch_write_transaction()),
            )
            .build();
        let mut applied = 0_i64;
        self.block_on_update(async || {
            let mut stream = transaction
                .execute_streaming(groups)
                .await
                .map_err(from_spanner)?;
            let mut first_error = None;
            while let Some(response) = stream.next().await {
                let response = response.map_err(from_spanner)?;
                match response.status.as_ref().filter(|s| s.code != 0) {
                    None => applied += response.indexes.len() as i64,
                    Some(status) if first_error.is_none() => {
                        first_error = Some(from_status_parts(
                            status.code,
                            &status.message,
                            &status.details,
                        ));
                    }
                    Some(_) => {}
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(applied),
            }
        })
        .map_err(|error| note_rows_already_committed(error, prior_total + applied))
    }
}

/// Validate `adbc.ingest.target_catalog` against `own`, the connection's database id. Ingest can't
/// cross databases, so any other name, including adbc.h's `""` for "no catalog", is unsupported.
pub(super) fn check_target_catalog(catalog: String, own: &str) -> Result<String> {
    if catalog == own {
        Ok(catalog)
    } else {
        Err(unsupported(format!(
            "ingest target catalog {catalog:?}: this connection can only write to {own:?}; \
             set adbc.ingest.target_catalog to that or leave it unset"
        )))
    }
}

/// Parse `adbc.ingest.mode`, accepting the canonical `adbc.ingest.mode.*` values and their short
/// forms (`append`, `create`, ...).
pub(super) fn ingest_mode_option(key: &OptionStatement, value: OptionValue) -> Result<IngestMode> {
    use adbc_core::constants::{
        ADBC_INGEST_OPTION_MODE_APPEND, ADBC_INGEST_OPTION_MODE_CREATE,
        ADBC_INGEST_OPTION_MODE_CREATE_APPEND, ADBC_INGEST_OPTION_MODE_REPLACE,
    };
    match string_option(key, value)?.as_str() {
        ADBC_INGEST_OPTION_MODE_APPEND | "append" => Ok(IngestMode::Append),
        ADBC_INGEST_OPTION_MODE_CREATE | "create" => Ok(IngestMode::Create),
        ADBC_INGEST_OPTION_MODE_CREATE_APPEND | "create_append" => Ok(IngestMode::CreateAppend),
        ADBC_INGEST_OPTION_MODE_REPLACE | "replace" => Ok(IngestMode::Replace),
        other => Err(invalid_argument(format!(
            "ingest mode {other:?} is not supported; use {ADBC_INGEST_OPTION_MODE_CREATE}, \
             {ADBC_INGEST_OPTION_MODE_APPEND}, {ADBC_INGEST_OPTION_MODE_CREATE_APPEND} or \
             {ADBC_INGEST_OPTION_MODE_REPLACE}"
        ))),
    }
}

/// Add to a failed autocommit ingest's error how many rows were already committed and remain in
/// the table. On the BatchWrite path `committed` includes the failing chunk's applied groups.
///
/// When [`commit_outcome_unknown`], the note also warns that the failing chunk may have landed.
/// Status, vendor code and details are preserved.
fn note_rows_already_committed(error: Error, committed: i64) -> Error {
    let mut notes = Vec::new();
    if committed > 0 {
        notes.push(format!(
            "{committed} row(s) from this bulk ingest were already committed and remain in the \
             table"
        ));
    }
    if commit_outcome_unknown(&error) {
        notes.push(
            "this chunk's own commit outcome is unknown: it may still have landed server-side, so \
             retrying could duplicate rows"
                .to_string(),
        );
    }
    if notes.is_empty() {
        return error;
    }
    annotate(error, |message| format!("{message} ({})", notes.join("; ")))
}

/// Mutations per ingest chunk. Spanner allows about 80,000 per commit, but secondary-index entries
/// the driver can't see count too, so stay at a quarter of that.
const INGEST_CHUNK_MUTATION_LIMIT: usize = 20_000;

/// Approximate bytes per ingest chunk. Well under Spanner's 100 MB commit limit and typical 10 MB
/// gRPC request limits.
const INGEST_CHUNK_BYTE_BUDGET: usize = 4 * 1024 * 1024;

/// A bound row: its batch and its index there.
type BoundRow<'a> = (&'a RecordBatch, usize);

fn rows_of(batches: &[RecordBatch]) -> impl Iterator<Item = BoundRow<'_>> {
    batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(move |row| (batch, row)))
}

fn insert_mutations<'a>(
    target: &str,
    rows: impl Iterator<Item = BoundRow<'a>>,
) -> Result<Vec<Mutation>> {
    rows.map(|(batch, row)| Ok(bind::insert_mutation(target, batch, row)?.0))
        .collect()
}

/// Cut the rows of `batches`, in order, into chunks for one commit each, and call `write` with each
/// chunk's rows and insert mutations before building the next. Each row costs its column count in
/// mutations.
fn for_each_chunk<'a>(
    batches: &'a [RecordBatch],
    target: &str,
    mut write: impl FnMut(&[BoundRow<'a>], Vec<Mutation>) -> Result<()>,
) -> Result<()> {
    let (mut rows, mut mutations, mut bytes) = (Vec::new(), Vec::new(), 0);
    for (batch, row) in rows_of(batches) {
        let (mutation, row_bytes) = bind::insert_mutation(target, batch, row)?;
        // A chunk's first row always fits, so an oversized row gets a chunk of its own.
        if !rows.is_empty()
            && ((rows.len() + 1) * batch.num_columns() > INGEST_CHUNK_MUTATION_LIMIT
                || bytes + row_bytes > INGEST_CHUNK_BYTE_BUDGET)
        {
            write(&rows, std::mem::take(&mut mutations))?;
            rows.clear();
            bytes = 0;
        }
        rows.push((batch, row));
        mutations.push(mutation);
        bytes += row_bytes;
    }
    if rows.is_empty() {
        return Ok(());
    }
    write(&rows, mutations)
}

#[cfg(test)]
mod tests;
