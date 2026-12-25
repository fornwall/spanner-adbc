use super::*;
use arrow_array::{
    Array, BooleanArray, Int16Array, Int32Array, Int64Array, RecordBatch, UInt32Array,
};
use arrow_schema::Field;

/// The value in `row` as text. Null fields of a struct are left out.
pub(crate) fn text(array: &dyn Array, row: usize) -> String {
    macro_rules! value {
        ($array:ty) => {
            array.as_any().downcast_ref::<$array>().unwrap().value(row)
        };
    }
    if array.is_null(row) {
        return "null".into();
    }
    match array.data_type() {
        DataType::Utf8 => value!(StringArray).into(),
        DataType::Boolean => value!(BooleanArray).to_string(),
        DataType::Int16 => value!(Int16Array).to_string(),
        DataType::Int32 => value!(Int32Array).to_string(),
        DataType::Int64 => value!(Int64Array).to_string(),
        DataType::UInt32 => value!(UInt32Array).to_string(),
        DataType::Union(..) => text(&value!(UnionArray), 0),
        DataType::List(_) => {
            let list = value!(ListArray);
            let items: Vec<_> = (0..list.len()).map(|item| text(&list, item)).collect();
            format!("[{}]", items.join(", "))
        }
        DataType::Struct(fields) => {
            let columns = array.as_any().downcast_ref::<StructArray>().unwrap();
            let fields: Vec<_> = fields
                .iter()
                .zip(columns.columns())
                .filter(|(_, column)| column.is_valid(row))
                .map(|(field, column)| format!("{}: {}", field.name(), text(column, row)))
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
        other => panic!("no text for {other}"),
    }
}

/// String columns from rows with a `|` between their cells, where `-` is NULL.
pub(crate) fn string_columns(rows: &[&str]) -> Vec<ArrayRef> {
    let column = |index| -> ArrayRef {
        let cells = rows.iter().map(|row| row.split('|').nth(index).unwrap());
        let cells = cells.map(|cell| (cell != "-").then_some(cell));
        Arc::new(StringArray::from_iter(cells))
    };
    (0..rows[0].split('|').count()).map(column).collect()
}

pub(crate) fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    let columns = columns.into_iter().enumerate();
    RecordBatch::try_from_iter(columns.map(|(index, column)| (index.to_string(), column))).unwrap()
}

#[test]
fn list_of_offset_overflow_is_an_error_not_a_panic() {
    let item = Arc::new(Field::new("item", DataType::Int64, false));
    let child: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
    let error = list_of(item, &[usize::MAX, 1], child, None).unwrap_err();
    assert_eq!(error.status, Status::Internal);
}
