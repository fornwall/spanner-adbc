"""Transactions and row counts through DBAPI cursors."""

import pytest

from conftest import database_options

import spanner_adbc.dbapi as spanner
from spanner_adbc import StatementOptions


def _connect(database, *, autocommit):
    return spanner.connect(db_kwargs=database_options(database), autocommit=autocommit)


def test_failed_commit_keeps_buffer_until_rollback(spanner_database):
    with _connect(spanner_database, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DROP TABLE IF EXISTS AdbcPyFailedCommit; "
                "CREATE TABLE AdbcPyFailedCommit (Id INT64 NOT NULL) PRIMARY KEY (Id)"
            )
            cur.execute("INSERT INTO AdbcPyFailedCommit (Id) VALUES (1)")
        conn.commit()

        with conn.cursor() as cur:
            # Buffered: the duplicate key is only detected when the commit runs the DML.
            cur.execute("INSERT INTO AdbcPyFailedCommit (Id) VALUES (1)")
            assert cur.rowcount == -1
        with pytest.raises(spanner.IntegrityError, match="(?i)exist"):
            conn.commit()
        # The failed work stays buffered, as the Python README says.
        with pytest.raises(spanner.IntegrityError, match="(?i)exist"):
            conn.commit()
        conn.rollback()

        with conn.cursor() as cur:
            cur.execute("INSERT INTO AdbcPyFailedCommit (Id) VALUES (2)")
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("SELECT Id FROM AdbcPyFailedCommit ORDER BY Id")
            assert cur.fetchall() == [(1,), (2,)]
        conn.rollback()


def test_rowcount_after_execute(spanner_database):
    with _connect(spanner_database, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DROP TABLE IF EXISTS AdbcPyRowcount; "
                "CREATE TABLE AdbcPyRowcount (Id INT64 NOT NULL, V STRING(MAX)) PRIMARY KEY (Id)"
            )
            assert cur.rowcount == -1
            cur.execute("INSERT INTO AdbcPyRowcount (Id, V) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            assert cur.rowcount == 3
            cur.execute(
                "UPDATE AdbcPyRowcount SET V = 'x' WHERE Id < 3; "
                "DELETE FROM AdbcPyRowcount WHERE Id = 3"
            )
            assert cur.rowcount == 3
            cur.execute("UPDATE AdbcPyRowcount SET V = 'y' WHERE TRUE THEN RETURN Id")
            assert cur.rowcount == 2
            assert sorted(cur.fetch_arrow_table().column("Id").to_pylist()) == [1, 2]
            cur.execute("SELECT Id FROM AdbcPyRowcount")
            assert cur.rowcount == -1
            cur.fetchall()
        with conn.cursor() as cur:
            cur.adbc_statement.set_options(**{StatementOptions.DML_PARTITIONED.value: "true"})
            cur.execute("UPDATE AdbcPyRowcount SET V = 'p' WHERE TRUE")
            assert cur.rowcount == 2

    with _connect(spanner_database, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM AdbcPyRowcount WHERE TRUE")
            # Buffered DML runs at commit, so its count is unknown.
            assert cur.rowcount == -1
        conn.commit()
