//! Manual-transaction state shared by a connection and its statements.

use std::sync::{Arc, Mutex};

use adbc_core::error::Result;
use google_cloud_spanner::mutation::Mutation;
use google_cloud_spanner::statement::Statement as SpannerSql;
use google_cloud_wkt::Timestamp;

use crate::error::invalid_state;
use crate::staleness::SharedTimestamp;

/// What a manual transaction holds, fixed by its first statement. DDL has no kind: it runs
/// immediately and leaves the transaction alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnKind {
    /// Queries on one snapshot.
    Read,
    /// DML and bulk-ingest mutations, applied atomically on commit.
    Dml,
}

impl TxnKind {
    /// How the kind reads in an error message.
    fn what(self) -> &'static str {
        match self {
            TxnKind::Read => "a query",
            TxnKind::Dml => "DML",
        }
    }

    /// Why work of the other kind cannot join a transaction of this kind.
    fn rationale(self) -> &'static str {
        match self {
            TxnKind::Read => "the transaction is pinned to a multi-use read-only snapshot",
            TxnKind::Dml => {
                "the buffered DML is applied at commit, so a query would not observe the \
                 pending writes (no read-your-writes)"
            }
        }
    }
}

/// The writes a commit applies atomically.
#[derive(Debug, Clone)]
pub(super) struct Writes {
    /// Built statements, so parameterized DML keeps its bound values.
    pub(super) statements: Vec<SpannerSql>,
    /// Spanner applies these at commit, after every statement, whatever the issue order.
    pub(super) mutations: Vec<Mutation>,
}

/// A manual transaction's kind and payload. Keeping the payload in the variant makes a read-only
/// snapshot and buffered DML mutually exclusive.
#[derive(Debug)]
pub(super) enum ManualTxn {
    /// No statement has fixed the kind yet.
    Unset,
    /// Shared by every query in the transaction, which each hold a clone while they start.
    Read(SharedTimestamp),
    /// Never empty. The `Arc` lets a commit apply the writes without copying them or holding the
    /// [`SharedTxn`] lock.
    Dml(Arc<Writes>),
}

impl ManualTxn {
    fn kind(&mut self) -> Option<TxnKind> {
        match self {
            ManualTxn::Unset => None,
            // `get_mut` fails while a query is starting. If every query so far has failed, there is
            // no timestamp and the kind is still open.
            ManualTxn::Read(shared) => {
                (shared.initialized() || Arc::get_mut(shared).is_none()).then_some(TxnKind::Read)
            }
            ManualTxn::Dml(_) => Some(TxnKind::Dml),
        }
    }
}

/// Transaction state shared between a connection and the statements it creates.
#[derive(Debug)]
pub(crate) struct TxnState {
    pub(super) autocommit: bool,
    /// Always `Unset` in autocommit mode.
    pub(super) txn: ManualTxn,
}

impl TxnState {
    pub(super) fn new() -> Self {
        Self {
            autocommit: true,
            txn: ManualTxn::Unset,
        }
    }

    pub(crate) fn autocommit(&self) -> bool {
        self.autocommit
    }

    /// Fail with `InvalidState` if a manual transaction already holds work of the other kind.
    ///
    /// [`Self::buffer`] and [`Self::read_timestamp`] call this under the [`SharedTxn`] lock, which
    /// keeps the kinds exclusive under concurrent statements. Read paths also call it up front so
    /// a mixed-kind query fails before doing any work.
    pub(crate) fn check_kind_allowed(&mut self, attempted: TxnKind) -> Result<()> {
        if self.autocommit {
            return Ok(());
        }
        let Some(active) = self.txn.kind() else {
            return Ok(());
        };
        if active == attempted {
            return Ok(());
        }
        Err(invalid_state(format!(
            "cannot run {} in a manual transaction that began with {}: {}. A manual transaction \
             is either queries or DML, fixed by its first statement. Commit or \
             roll back the transaction first.",
            attempted.what(),
            active.what(),
            active.rationale(),
        )))
    }

    /// The read timestamp that a query shares with the others of its transaction, or `None` in
    /// autocommit mode.
    pub(crate) fn read_timestamp(&mut self) -> Result<Option<SharedTimestamp>> {
        if self.autocommit {
            return Ok(None);
        }
        self.check_kind_allowed(TxnKind::Read)?;
        if let ManualTxn::Read(shared) = &self.txn {
            return Ok(Some(shared.clone()));
        }
        let shared = SharedTimestamp::default();
        self.txn = ManualTxn::Read(shared.clone());
        Ok(Some(shared))
    }

    /// The read timestamp of a manual transaction's snapshot, if a query has begun it.
    pub(crate) fn begun_snapshot(&self) -> Option<Timestamp> {
        match &self.txn {
            ManualTxn::Read(shared) => shared.get().copied(),
            _ => None,
        }
    }

    /// Buffer DML and bulk-ingest mutations, which count as DML, for the next commit.
    pub(crate) fn buffer(
        &mut self,
        statements: Vec<SpannerSql>,
        mutations: Vec<Mutation>,
    ) -> Result<()> {
        self.check_kind_allowed(TxnKind::Dml)?;
        if statements.is_empty() && mutations.is_empty() {
            return Ok(());
        }
        if let ManualTxn::Dml(writes) = &mut self.txn {
            // Copies the writes only while a commit is applying them.
            let writes = Arc::make_mut(writes);
            writes.statements.extend(statements);
            writes.mutations.extend(mutations);
        } else {
            self.txn = ManualTxn::Dml(Arc::new(Writes {
                statements,
                mutations,
            }));
        }
        Ok(())
    }

    /// Remove the `applied` writes after their commit. Writes buffered while it ran sit behind
    /// them and stay pending; without any, the next statement picks a fresh kind.
    pub(super) fn finish_commit(&mut self, applied: &Arc<Writes>) {
        if let ManualTxn::Dml(writes) = &mut self.txn
            && !Arc::ptr_eq(writes, applied)
        {
            let writes = Arc::make_mut(writes);
            writes.statements.drain(..applied.statements.len());
            writes.mutations.drain(..applied.mutations.len());
        } else {
            self.txn = ManualTxn::Unset;
        }
    }
}

/// A handle to a connection's transaction state, shared with its statements.
pub(crate) type SharedTxn = Arc<Mutex<TxnState>>;

/// Lock the shared [`TxnState`], ignoring poisoning.
///
/// No method leaves the state half-updated, so it is safe to use after a panic. Propagating the
/// poison would make every later transaction call on the connection panic across the C ABI.
pub(crate) fn lock_txn(txn: &SharedTxn) -> std::sync::MutexGuard<'_, TxnState> {
    txn.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
