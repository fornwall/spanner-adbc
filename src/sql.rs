//! GoogleSQL lexing, statement classification/splitting, identifier quoting and parameter names.
//!
//! All SQL inspection shares one lexer so quoted literals and comments have consistent boundaries.
//! Classification routes DDL to the admin API and DML to read/write transactions; splitting lets
//! each API accept a batch. DDL batches are not transactional.

use crate::error::invalid_argument;
use adbc_core::error::Result;

/// Leading keywords that identify a Spanner DDL statement.
const DDL_KEYWORDS: &[&str] = &[
    "CREATE", "DROP", "ALTER", "RENAME", "GRANT", "REVOKE", "ANALYZE",
];

/// Leading keywords that identify a Spanner DML statement.
const DML_KEYWORDS: &[&str] = &["INSERT", "UPDATE", "DELETE"];

/// Whether the first nonempty statement is DDL, ignoring comments and statement hints.
pub(crate) fn is_ddl(sql: &str) -> bool {
    first_keyword(sql).is_some_and(|kw| DDL_KEYWORDS.iter().any(|k| kw.eq_ignore_ascii_case(k)))
}

/// Whether the first nonempty statement is DML (`INSERT`/`UPDATE`/`DELETE`).
pub(crate) fn is_dml(sql: &str) -> bool {
    first_keyword(sql).is_some_and(|kw| DML_KEYWORDS.iter().any(|k| kw.eq_ignore_ascii_case(k)))
}

/// Whether `sql` contains a top-level `THEN RETURN` clause, making it DML that returns rows.
///
/// `RETURN` is not reserved, so in `CASE WHEN c THEN return END` it may be a column; `THEN` only
/// counts outside `CASE ... END`. An unbalanced `END` saturates the depth at zero.
pub(crate) fn is_dml_returning(sql: &str) -> bool {
    let mut after_then = false;
    let mut case_depth = 0usize;
    let mut tokens = lex(sql).peekable();
    while let Some(token) = tokens.next() {
        let is = |keyword| token.eq_ignore_ascii_case(keyword);
        if after_then && case_depth == 0 && is("RETURN") {
            return true;
        }
        after_then = is("THEN");
        if is("CASE") {
            case_depth += 1;
        } else if is("END") {
            case_depth = case_depth.saturating_sub(1);
        } else if token == "." || token == "@" {
            // Here a reserved word is a name, as in `t.case` and `@end`.
            tokens.next_if(|next| next.starts_with(is_ident_char));
        } else if token.starts_with(|c: char| c.is_ascii_digit()) {
            // The point in `1.` does not make a name of the next word.
            tokens.next_if_eq(&".");
        }
    }
    false
}

/// Split `sql` into GoogleSQL tokens: words (runs of `[A-Za-z0-9_]`), literals and quoted
/// identifiers with their delimiters, and other single characters. Whitespace and comments are
/// skipped. An unterminated literal or comment runs to the end of input.
///
/// A literal prefix (`r`, `b`, `rb`, `br`) is a token of its own because it does not change where
/// the literal ends. So are `@`, `{` and a parameter name: Spanner accepts `@ {HINT=1} UPDATE ...`
/// and `@/*c*/p`.
fn lex(sql: &str) -> Lexer<'_> {
    Lexer { rest: sql }
}

struct Lexer<'a> {
    /// The input after the last token.
    rest: &'a str,
}

impl<'a> Iterator for Lexer<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        let sql = skip_whitespace_and_comments(self.rest);
        let first = sql.chars().next()?;
        let end = match first {
            '\'' | '"' | '`' => quoted_end(sql, first),
            _ if is_ident_char(first) => sql.find(|c| !is_ident_char(c)),
            _ => Some(first.len_utf8()),
        };
        let (token, rest) = sql.split_at(end.unwrap_or(sql.len()));
        self.rest = rest;
        Some(token)
    }
}

fn skip_whitespace_and_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        sql = if sql.starts_with('#') || sql.starts_with("--") {
            // GoogleSQL ends a line comment at `\r` as well as `\n`.
            sql.split_once(['\n', '\r']).map_or("", |(_, rest)| rest)
        } else if let Some(comment) = sql.strip_prefix("/*") {
            comment.split_once("*/").map_or("", |(_, rest)| rest)
        } else {
            return sql;
        };
    }
}

/// Where the literal or quoted identifier that starts `sql` ends, or `None` if it is unterminated.
///
/// Raw literals still escape quotes with backslashes, so `r'x\'; DROP TABLE t'` is one string.
/// Scanning past invalid newlines can hide a statement boundary but cannot introduce one.
fn quoted_end(sql: &str, quote: char) -> Option<usize> {
    let delimiter = match sql.get(..3) {
        Some(triple @ ("'''" | "\"\"\"")) => triple,
        _ => &sql[..1],
    };
    let mut end = delimiter.len();
    loop {
        end += sql[end..].find(quote)?;
        let backslashes = sql[..end].bytes().rev().take_while(|&b| b == b'\\');
        if backslashes.count() % 2 == 0 && sql[end..].starts_with(delimiter) {
            return Some(end + delimiter.len());
        }
        end += 1;
    }
}

fn is_ident_char(c: char) -> bool {
    c == '_' || c.is_ascii_alphanumeric()
}

/// Borrow trimmed statements separated by `;` outside literals, identifiers and comments.
/// Comment-only segments are omitted so they do not count toward single-statement limits.
pub(crate) fn split_statements(sql: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    let mut lexer = lex(sql);
    let mut start = 0;
    let mut has_statement = false;
    while let Some(token) = lexer.next() {
        if token == ";" {
            let end = sql.len() - lexer.rest.len();
            if has_statement {
                statements.push(sql[start..end - 1].trim());
            }
            start = end;
            has_statement = false;
        } else {
            has_statement = true;
        }
    }
    if has_statement {
        statements.push(sql[start..].trim());
    }
    statements
}

/// Spanner's query API rejects trailing `;`, so return the single statement without terminators.
/// Leave empty input and multiple statements unchanged for Spanner to reject.
pub(crate) fn strip_trailing_terminators(sql: &str) -> &str {
    match split_statements(sql).as_slice() {
        [statement] => statement,
        _ => sql,
    }
}

/// The first token after empty statements, comments and `@{...}` hints. A quoted `}` does not close
/// a hint, and an unterminated hint consumes the rest.
fn first_keyword(sql: &str) -> Option<&str> {
    let mut tokens = lex(sql).peekable();
    loop {
        match tokens.next()? {
            ";" => {}
            "@" if tokens.peek() == Some(&"{") => {
                tokens.find(|token| *token == "}");
            }
            token => return Some(token),
        }
    }
}

/// Distinct `@name` parameters in order of first appearance, which binding and
/// `get_parameter_schema` follow.
///
/// Literals, comments, hints (`@{...}`) and system variables (`@@var`) are skipped. Spanner allows
/// whitespace or a comment after `@`, and backtick-quoted names: `@ p`, `@/*c*/p` and `` @`p` ``
/// all name `p`. A quoted name containing a backslash escape is skipped rather than guessed at.
///
/// Spanner matches names case-insensitively and rejects two spellings of one name as "Duplicate
/// parameter name", so names are deduplicated case-insensitively, keeping the first spelling.
pub(crate) fn named_parameters(sql: &str) -> Vec<String> {
    let mut params: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut tokens = lex(sql);
    while tokens.any(|token| token == "@") {
        // For `@@var` this is the second `@`, which must not start a parameter.
        let Some(token) = tokens.next() else { break };
        let name = match token.strip_prefix('`') {
            Some(quoted) => quoted
                .strip_suffix('`')
                .filter(|name| !name.is_empty() && !name.contains('\\')),
            // A word may start with a digit, but `@1` is not a parameter.
            None => Some(token)
                .filter(|word| word.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic())),
        };
        if let Some(name) = name
            && seen.insert(name.to_ascii_lowercase())
        {
            params.push(name.to_string());
        }
    }
    params
}

/// Whether `sql` has a `?` outside literals, quoted identifiers and comments: a positional
/// placeholder from another SQL dialect, which GoogleSQL doesn't accept.
pub(crate) fn has_positional_placeholder(sql: &str) -> bool {
    lex(sql).any(|token| token == "?")
}

/// Backtick-quote a Spanner identifier, rejecting empty names and unsafe characters.
/// DDL treats backslashes literally while queries interpret them as escapes, so escaping cannot
/// safely represent backticks or backslashes on both paths.
pub(crate) fn quote_ident(ident: &str) -> Result<String> {
    if ident.is_empty() {
        return Err(invalid_argument(
            "invalid SQL identifier: the name is empty, which Spanner rejects as an invalid empty \
             identifier",
        ));
    }
    if let Some(bad) = ident
        .chars()
        .find(|&c| c == '`' || c == '\\' || c.is_control())
    {
        return Err(invalid_argument(format!(
            "invalid SQL identifier {ident:?}: a name cannot contain {bad:?}, because Spanner's \
             DDL parser does not honour backslash escapes inside backticks and would read the \
             remainder of the name as SQL"
        )));
    }
    Ok(format!("`{ident}`"))
}

/// Quote a table name, qualified by `db_schema` unless it is empty (Spanner's default schema).
/// Named schemas are single-level, so `a.b` quotes to one identifier, `` `a.b` ``.
pub(crate) fn qualified_table(db_schema: Option<&str>, table_name: &str) -> Result<String> {
    match db_schema.filter(|s| !s.is_empty()) {
        Some(schema) => Ok(format!(
            "{}.{}",
            quote_ident(schema)?,
            quote_ident(table_name)?
        )),
        None => quote_ident(table_name),
    }
}

#[cfg(test)]
mod tests;
