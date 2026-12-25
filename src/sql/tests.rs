use super::*;
use adbc_core::error::Status;

/// Every function here relies on tokens to end where Spanner ends them. Reading a `\'` as the end of
/// a literal, for one, would make statements of the rest of the text.
#[test]
fn tokens_end_where_spanner_ends_them() {
    for (sql, tokens) in [
        ("a_1+`b c`.2é", &["a_1", "+", "`b c`", ".", "2", "é"][..]),
        ("/**/a/* b */ /*/c*/ d # e", &["a", "d"]),
        ("a -- b\nc # d\ne", &["a", "c", "e"]),
        // The emulator returns two columns for `SELECT 1 -- c\r, 2`.
        ("a -- b\rc # d\re", &["a", "c", "e"]),
        (
            r#"'a "b' "c 'd" `e"`"#,
            &[r#"'a "b'"#, r#""c 'd""#, "`e\"`"],
        ),
        ("'''a''b''' '' c", &["'''a''b'''", "''", "c"]),
        (r#""""a""b""" "" c"#, &[r#""""a""b""""#, r#""""#, "c"]),
        (r"'''a\'''b''' c", &[r"'''a\'''b'''", "c"]),
        (r"'😀\é' `é`", &[r"'😀\é'", "`é`"]),
        // The emulator reads `r'x\'; SELECT 2'` as one string, so a raw literal escapes too.
        (r"r'a\' b", &["r", r"'a\' b"]),
        (r"r'a\\' b", &["r", r"'a\\'", "b"]),
        // Unterminated literals and comments run to the end of input.
        ("a 'b ; c", &["a", "'b ; c"]),
        ("a /* b ; c", &["a"]),
    ] {
        assert_eq!(lex(sql).collect::<Vec<_>>(), tokens, "{sql:?}");
    }
}

/// dbt submits its swap as one batch. Spanner rejects a batch with an empty statement, so segments
/// with only comments go. Other comments stay with their statement.
#[test]
fn a_batch_splits_into_its_nonempty_statements() {
    let batch = "CREATE TABLE tmp (id INT64) PRIMARY KEY (id);\n\
                 /* swap in the rebuilt table */;\n\
                 RENAME TABLE tmp TO target -- ;\n; ;\n\
                 # done";
    let create = "CREATE TABLE tmp (id INT64) PRIMARY KEY (id)";
    let rename = "RENAME TABLE tmp TO target -- ;";
    assert_eq!(split_statements(batch), [create, rename]);
    assert_eq!(split_statements("a ';' /* ; */;b"), ["a ';' /* ; */", "b"]);
    // Punctuation is kept for Spanner to reject.
    assert_eq!(split_statements("SELECT 1; ()"), ["SELECT 1", "()"]);
    assert!(split_statements("-- a\n /* b */ ; # c").is_empty());
}

/// Spanner's query API rejects a trailing `;`; the conformance suite sends
/// `SELECT current_date;;;`.
#[test]
fn a_single_statement_loses_its_terminators() {
    for (sql, stripped) in [
        ("SELECT current_date;;;", "SELECT current_date"),
        (";SELECT 1;\n-- c\n;", "SELECT 1"),
        ("SELECT 1 -- c", "SELECT 1 -- c"),
        // Spanner rejects these.
        ("SELECT 1; SELECT 2;", "SELECT 1; SELECT 2;"),
        (" ;; ", " ;; "),
    ] {
        assert_eq!(strip_trailing_terminators(sql), stripped);
    }
}

#[test]
fn the_first_keyword_tells_ddl_and_dml() {
    for sql in [
        "CREATE TABLE t (id INT64) PRIMARY KEY (id)",
        "  drop table t",
        "ALTER TABLE t ADD COLUMN c STRING(MAX)",
        "RENAME TABLE a TO b",
        "GRANT SELECT ON TABLE t TO ROLE r",
        "REVOKE SELECT ON TABLE t FROM ROLE r",
        "ANALYZE",
        "; /* c */ ; -- c\nCREATE INDEX i ON t(c)",
        "@ {A=1} CREATE INDEX i ON t(c)",
    ] {
        assert!(is_ddl(sql) && !is_dml(sql), "{sql}");
    }
    for sql in [
        "INSERT INTO t (id) VALUES (1)",
        "  update t SET c = 1 WHERE true",
        "; /* c */ ; -- c\nDELETE FROM t WHERE true",
        "@{PDML_MAX_PARALLELISM=8} -- c\n DELETE FROM t WHERE true",
        // A quoted `}` does not close the hint.
        "@{A=1} @{B='}'} DELETE FROM t WHERE true",
        // Spanner accepts these. Without the keyword, the DML would go to a read-only transaction.
        "@\n{A=1} DELETE FROM t WHERE true",
        "@/* c */{A=1} DELETE FROM t WHERE true",
    ] {
        assert!(is_dml(sql) && !is_ddl(sql), "{sql}");
    }
    for sql in [
        "SELECT 1",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "(SELECT 1)",
        "GRAPH g MATCH (n) RETURN n.id",
        "@{JOIN_METHOD=HASH_JOIN} SELECT * FROM t",
        "`update` t",
        "update_t",
        "@@update",
        "@{unterminated UPDATE t",
        "",
    ] {
        assert!(!is_dml(sql) && !is_ddl(sql), "{sql}");
    }
}

/// `RETURN` is not reserved, so it can name a column of a `CASE` branch, while reserved words are
/// names after `.` and `@`. The emulator agrees on which of these return rows. A clause that isn't
/// recognized loses them, and one seen by mistake makes manual transactions refuse the DML.
#[test]
fn then_return_is_a_clause_outside_case_expressions() {
    for sql in [
        "insert into t (id) values (1) then return *",
        "DELETE FROM t WHERE true THEN /* c */ -- c\n RETURN id",
        "UPDATE t SET a = CASE WHEN b THEN return ELSE 0 END WHERE true THEN RETURN a",
        "UPDATE t SET a = CASE WHEN b THEN CASE WHEN c THEN 1 END END WHERE true THEN RETURN a",
        "UPDATE t SET a = b END WHERE true THEN RETURN a",
        "UPDATE t SET a = 'CASE' WHERE true THEN RETURN a",
        "UPDATE t SET `case` = 1 WHERE true THEN RETURN `case`",
        "UPDATE t SET a = 1 WHERE t . /* c */ CASE = 1 THEN RETURN a",
        "UPDATE t SET a = @ case WHERE true THEN RETURN a",
        // A trailing decimal point does not make a name of the next word.
        "UPDATE t SET a = 1 WHERE b < 1.THEN RETURN a",
        "UPDATE t SET a = CASE WHEN b THEN 1. END WHERE true THEN RETURN a",
    ] {
        assert!(is_dml_returning(sql), "{sql}");
    }
    for sql in [
        "INSERT INTO t (id) VALUES (1)",
        "UPDATE t SET a = 'THEN RETURN' WHERE true",
        "UPDATE t SET a = 1 /* THEN RETURN */ WHERE true -- THEN RETURN",
        "UPDATE t SET a = x_then WHERE return_value = 1",
        "UPDATE t SET a = CASE WHEN b THEN return WHEN c THEN return ELSE d END WHERE true",
        "UPDATE t SET a = CASE WHEN b THEN CASE WHEN c THEN return END END WHERE true",
        "UPDATE t SET a = CASE WHEN b THEN t.end WHEN c THEN return END WHERE true",
        "UPDATE t SET a = CASE WHEN b < @end THEN return END WHERE true",
        "UPDATE t SET a = (SELECT t.then return FROM t LIMIT 1) WHERE true",
        "UPDATE t SET a = t.then + return WHERE true",
    ] {
        assert!(!is_dml_returning(sql), "{sql}");
    }
}

/// A missed parameter makes valid SQL unbindable. The emulator takes each of these spellings.
#[test]
fn named_parameters_are_found_once_in_every_spelling() {
    for (sql, params) in [
        ("SELECT @b, @a, @_1, @a", &["b", "a", "_1"][..]),
        (
            "SELECT @ a, @/* c */b, @\n  c, @`d`, @`e f`",
            &["a", "b", "c", "d", "e f"],
        ),
        // Spanner rejects two spellings of one name as "Duplicate parameter name".
        ("SELECT @b, @a, @B, @A", &["b", "a"]),
        ("SELECT '@x', `@x`, @a -- @x\n /* @x */", &["a"]),
        // Neither hints nor system variables are parameters.
        ("@{A=1} SELECT @a FROM t@ {FORCE_INDEX=i}, @@b", &["a"]),
        ("SELECT @1, @``", &[]),
        (r"SELECT @`a\`b`", &[]),
        ("SELECT @`", &[]),
        ("SELECT @`é", &[]),
        ("SELECT @", &[]),
    ] {
        assert_eq!(named_parameters(sql), params, "{sql:?}");
    }
}

#[test]
fn a_question_mark_outside_literals_and_comments_is_a_placeholder() {
    assert!(has_positional_placeholder(
        "INSERT INTO t (a, b) VALUES (?,?)"
    ));
    assert!(!has_positional_placeholder(
        "SELECT '?', `?`, @a /* ? */ -- ?"
    ));
}

/// As the name of an ingest's column, the first refused one would add an INTERLEAVE clause with a
/// cascading delete to the DDL.
#[test]
fn only_names_that_backticks_can_hold_are_quoted() {
    // The emulator accepts all of these as column names.
    for name in ["plain", "create", "spaced name", "é", "a.b", "x-y", "1"] {
        assert_eq!(quote_ident(name).unwrap(), format!("`{name}`"));
        let qualified = qualified_table(Some("a.b"), name).unwrap();
        assert_eq!(qualified, format!("`a.b`.`{name}`"));
        for default in [None, Some("")] {
            let unqualified = qualified_table(default, name).unwrap();
            assert_eq!(unqualified, format!("`{name}`"));
        }
    }
    for name in [
        "k` INT64, Id INT64 NOT NULL) PRIMARY KEY (Id), INTERLEAVE IN PARENT p ON DELETE CASCADE --",
        r"a\b",
        "a\nb",
        "a\0b",
        "",
    ] {
        let mut refused = vec![quote_ident(name), qualified_table(Some("s"), name)];
        if !name.is_empty() {
            refused.push(qualified_table(Some(name), "t"));
        }
        for result in refused {
            assert_eq!(result.unwrap_err().status, Status::InvalidArguments);
        }
    }
}
