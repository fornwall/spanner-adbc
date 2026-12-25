#![no_main]

use libfuzzer_sys::fuzz_target;
use spanner_adbc::fuzzing::{is_ddl, is_dml, is_dml_returning, split_statements};

/// What may precede a statement without changing its classification. A bare `\r` ends a line
/// comment, and a quoted `}` does not close a hint.
const PREFIX: &str = " \t\n-- c\n# c\n-- c\r/* c */@{A=TRUE} @/* c */{B='}'}";

// Statement splitting and classification on arbitrary SQL.
fuzz_target!(|sql: String| {
    // Statements are trimmed slices of the input, in order.
    let statements = split_statements(&sql);
    let mut rest = sql.as_str();
    for statement in &statements {
        assert_eq!(*statement, statement.trim());
        let Some(start) = rest.find(statement) else {
            panic!("statement {statement:?} is not an in-order substring of {sql:?}");
        };
        rest = &rest[start + statement.len()..];
    }
    // Each is whole and not empty, so splitting them again finds the same ones. The newline ends a
    // line comment that would otherwise hide the separator.
    assert_eq!(split_statements(&statements.join("\n;")), statements);

    let classify = |sql: &str| (is_ddl(sql), is_dml(sql), is_dml_returning(sql));
    assert_eq!(
        classify(&format!("{PREFIX}{sql}")),
        classify(&sql),
        "{sql:?}"
    );
});
