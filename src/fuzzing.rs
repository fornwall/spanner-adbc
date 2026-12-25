/// Split a `;`-separated SQL batch into statements, honoring quotes and comments.
pub fn split_statements(sql: &str) -> Vec<&str> {
    crate::sql::split_statements(sql)
}
/// Whether the SQL begins with a DDL statement.
pub fn is_ddl(sql: &str) -> bool {
    crate::sql::is_ddl(sql)
}
/// Whether the SQL contains a top-level `THEN RETURN` clause.
pub fn is_dml_returning(sql: &str) -> bool {
    crate::sql::is_dml_returning(sql)
}
/// Parse a Spanner `DATE` string into Arrow `Date32` days.
pub fn parse_date_days(s: &str) -> Option<i32> {
    crate::conversion::parse_date_days(s)
}
/// Parse a Spanner `TIMESTAMP` string into epoch nanoseconds.
pub fn parse_timestamp_nanos(s: &str) -> Option<i64> {
    crate::conversion::parse_timestamp_nanos(s)
}
/// Parse a Spanner `NUMERIC` string into an unscaled `i128` (scale 9).
pub fn parse_numeric_i128(s: &str) -> Option<i128> {
    crate::conversion::parse_numeric_i128(s)
}
/// Match an ADBC `LIKE` pattern against a value.
pub fn like_match(pattern: &str, value: &str) -> bool {
    crate::metadata::like_match(pattern, value)
}
/// Whether the SQL begins with a DML statement (`INSERT`/`UPDATE`/`DELETE`).
pub fn is_dml(sql: &str) -> bool {
    crate::sql::is_dml(sql)
}
/// The distinct `@name` bind parameters of a query, in first-appearance order.
pub fn named_parameters(sql: &str) -> Vec<String> {
    crate::sql::named_parameters(sql)
}
/// Backtick-quote a Spanner identifier, or reject a name backticks cannot safely contain.
pub fn quote_ident(ident: &str) -> Option<String> {
    crate::sql::quote_ident(ident).ok()
}
/// Pair the parameters of `sql` with the columns of a batch named `column_names` (typed
/// `Int64`; pairing ignores types). Returns `None` after asserting that a rejection is
/// `InvalidArguments`.
pub fn resolve_parameter_names(
    sql: &str,
    column_names: &[String],
    bind_by_name: bool,
) -> Option<Vec<String>> {
    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    let fields: Vec<Field> = column_names
        .iter()
        .map(|name| Field::new(name, DataType::Int64, true))
        .collect();
    let batch = RecordBatch::new_empty(std::sync::Arc::new(Schema::new(fields)));
    match crate::bind::resolve_parameter_names(sql, &batch, bind_by_name) {
        Ok(names) => Some(names),
        Err(e) => {
            assert_eq!(
                e.status,
                adbc_core::error::Status::InvalidArguments,
                "resolve_parameter_names must reject with InvalidArguments: {e:?}"
            );
            None
        }
    }
}
/// Decode an opaque partition descriptor, returning whether it decoded.
///
/// A rejected descriptor must fail cleanly with `InvalidArguments`. An accepted one must
/// reach a byte-stable fixed point under the driver's encoder. The check starts from the
/// encoder's own output because serde does not preserve every input form: an integer literal
/// too large for `i64`/`u64` parses to an imprecise `f64`. One normalizing pass suffices.
pub fn decode_partition(descriptor: &[u8]) -> bool {
    match crate::connection::decode_partition(descriptor) {
        Ok(partition) => {
            use crate::connection::{decode_partition, encode_partition};
            let first = encode_partition(&partition).expect("a decoded partition re-encodes");
            let normalized =
                decode_partition(&first).expect("a re-encoded partition descriptor decodes");
            let bytes = encode_partition(&normalized).expect("a decoded partition re-encodes");
            let again =
                decode_partition(&bytes).expect("a re-encoded partition descriptor decodes");
            assert_eq!(
                bytes,
                encode_partition(&again).expect("a decoded partition re-encodes"),
                "enveloped partition descriptor round-trip changed the bytes"
            );
            true
        }
        Err(e) => {
            assert_eq!(
                e.status,
                adbc_core::error::Status::InvalidArguments,
                "decode_partition must reject with InvalidArguments: {e:?}"
            );
            assert!(
                e.message.contains("invalid partition descriptor")
                    || e.message.contains("not supported by this driver"),
                "unexpected rejection message: {}",
                e.message
            );
            false
        }
    }
}
/// Set the option `key` of a database, connection or statement to `value`, without network I/O.
///
/// What a setter accepts, the getter must return in a form that sets the same value again. A
/// rejected value must change nothing.
pub fn exercise_option(key: &str, value: &str) {
    use crate::options::SharedConfig;
    use adbc_core::options::OptionDatabase;
    use adbc_core::{Driver, Optionable};
    use std::sync::{LazyLock, Mutex};

    // Built once per process, so that runtime construction does not dominate fuzzing throughput.
    static DRIVER: LazyLock<Mutex<crate::SpannerDriver>> =
        LazyLock::new(|| Mutex::new(crate::SpannerDriver::try_new().unwrap()));
    type Targets = (SharedConfig, crate::SpannerDatabase);
    let mut targets: Targets = (
        SharedConfig::default(),
        DRIVER.lock().unwrap().new_database().unwrap(),
    );

    let option = || OptionDatabase::Other(key.to_string());
    let set = |(shared, database): &mut Targets, value: &str| {
        matches!(shared.set_option(key, value.into()), Ok(true))
            || database.set_option(option(), value.into()).is_ok()
    };
    let get = |(shared, database): &Targets| match shared.option_string(key) {
        Ok(value) => Some(value),
        Err(_) => database.get_option_string(option()).ok(),
    };

    let before = get(&targets);
    if !set(&mut targets, value) {
        assert_eq!(get(&targets), before, "changed by the rejected {value:?}");
    } else if let Some(stored) = get(&targets) {
        // An option that the value unset has no stored form.
        assert!(
            set(&mut targets, &stored),
            "{value:?} is stored as {stored:?}"
        );
        assert_eq!(get(&targets), Some(stored), "stored from {value:?}");
    }
}

#[cfg(test)]
mod tests;
