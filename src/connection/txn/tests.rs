//! Offline tests for the manual-transaction state machine.

use adbc_core::error::Status;

use super::{ManualTxn, Mutation, SpannerSql, TxnKind, TxnState};

fn sql(s: &str) -> SpannerSql {
    SpannerSql::builder(s).build()
}

fn mutation(id: i64) -> Mutation {
    Mutation::new_insert_builder("t").set("Id").to(id).build()
}

fn manual() -> TxnState {
    let mut st = TxnState::new();
    st.autocommit = false;
    st
}

#[test]
fn autocommit_allows_every_kind() {
    let mut st = TxnState::new();
    for kind in [TxnKind::Read, TxnKind::Dml] {
        st.check_kind_allowed(kind)
            .expect("autocommit allows every kind");
    }
}

#[test]
fn first_statement_fixes_the_transaction_kind() {
    let mut st = manual();
    // A write of zero rows is none.
    st.buffer(Vec::new(), Vec::new()).unwrap();
    for kind in [TxnKind::Read, TxnKind::Dml] {
        st.check_kind_allowed(kind)
            .expect("an unset transaction allows either first kind");
    }
    st.buffer(vec![sql("UPDATE a")], Vec::new())
        .expect("first DML fixes the kind");
    st.check_kind_allowed(TxnKind::Dml)
        .expect("more DML joins the transaction");
    let error = st.check_kind_allowed(TxnKind::Read).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(
        error.message.contains("read-your-writes"),
        "the query rejection should explain the read-your-writes hazard: {}",
        error.message
    );
    assert!(
        error.message.contains("began with DML"),
        "the rejection should name the active kind: {}",
        error.message
    );
}

/// Ingest mutations count as DML.
#[test]
fn mutations_share_the_dml_kind() {
    let mut st = manual();
    st.buffer(Vec::new(), vec![mutation(1)])
        .expect("first ingest fixes the kind to DML");
    st.buffer(vec![sql("UPDATE a")], Vec::new())
        .expect("DML joins an ingest-started transaction");
    let error = st.check_kind_allowed(TxnKind::Read).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
}

/// `finish_commit` removes only the applied prefix; a drained transaction resets to `Unset`.
#[test]
fn finish_commit_keeps_concurrently_buffered_work() {
    let buffered = |st: &TxnState| match &st.txn {
        ManualTxn::Dml(writes) => writes.clone(),
        other => panic!("no buffered writes: {other:?}"),
    };
    let mut st = manual();
    st.buffer(vec![sql("UPDATE a")], vec![mutation(1)]).unwrap();
    let applied = buffered(&st);
    // A statement buffers more while the commit RPC is in flight.
    st.buffer(vec![sql("UPDATE late")], vec![mutation(2)])
        .unwrap();
    st.finish_commit(&applied);
    let late = buffered(&st);
    assert_eq!(
        late.statements.iter().map(|s| s.sql()).collect::<Vec<_>>(),
        ["UPDATE late"]
    );
    assert_eq!(late.mutations, [mutation(2)]);
    st.finish_commit(&late);
    assert!(matches!(st.txn, ManualTxn::Unset));
}

#[test]
fn lock_txn_recovers_a_poisoned_mutex() {
    use std::sync::{Arc, Mutex};

    use super::lock_txn;

    let shared: Arc<Mutex<TxnState>> = Arc::new(Mutex::new(manual()));

    let poisoner = Arc::clone(&shared);
    std::thread::spawn(move || {
        let mut guard = poisoner.lock().unwrap();
        guard.buffer(vec![sql("UPDATE a")], Vec::new()).unwrap();
        panic!("poison the txn mutex");
    })
    .join()
    .unwrap_err();
    assert!(
        shared.is_poisoned(),
        "the panic should have poisoned the mutex"
    );

    // The guard sees the DML the poisoner buffered.
    let mut guard = lock_txn(&shared);
    guard
        .check_kind_allowed(TxnKind::Dml)
        .expect("the recovered DML transaction is still consistent and usable");
    assert_eq!(
        guard.check_kind_allowed(TxnKind::Read).unwrap_err().status,
        Status::InvalidState,
    );
}
