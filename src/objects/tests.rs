use super::*;
use crate::nested::tests::{batch, string_columns, text};
use arrow_array::StructArray;

fn objects(depth: ObjectDepth, schemas: &[DbSchema]) -> String {
    let batch = build(depth, "db", schemas).unwrap();
    assert_eq!(batch.schema(), *GET_OBJECTS_SCHEMA);
    assert_eq!(batch.num_rows(), 1);
    text(&StructArray::from(batch), 0)
}

/// A level below the depth is null, and so not in the text. At or above it, a level without entries
/// is an empty list.
#[test]
fn each_depth_adds_a_level() {
    let tables = ["|A|BASE TABLE", "|B|VIEW", "s|-|-"];
    let tables = batch(string_columns(&tables));
    let mut columns = string_columns(&[
        "|A|Id|NO|INT64|-|NEVER|YES",
        "|A|Region|YES|STRING(MAX)|'eu'|NEVER|NO",
        "|A|Twice|YES|INT64|-|ALWAYS|NO",
    ]);
    columns.push(Arc::new(Int64Array::from(vec![1, 2, 3])));
    columns.push(Arc::new(BooleanArray::from(vec![false; 3])));
    // The check reads no column.
    let constraints = [
        "|A|CK|CHECK|-|-|-|-",
        "|A|FK|FOREIGN KEY|Id|s|P|Key",
        "|A|FK|FOREIGN KEY|Region|s|P|Place",
        "|A|PK|PRIMARY KEY|Id|-|-|-",
    ];
    let details = (batch(columns), batch(string_columns(&constraints)));
    let schemas = assemble(&tables, Some(&details)).unwrap();

    let all = "{catalog_name: db, catalog_db_schemas: [\
         {db_schema_name: , db_schema_tables: [\
         {table_name: A, table_type: BASE TABLE, table_columns: [\
         {column_name: Id, ordinal_position: 1, xdbc_type_name: INT64, xdbc_nullable: 0, \
         xdbc_is_nullable: NO, xdbc_is_autoincrement: true, xdbc_is_generatedcolumn: false}, \
         {column_name: Region, ordinal_position: 2, xdbc_type_name: STRING(MAX), \
         xdbc_nullable: 1, xdbc_column_def: 'eu', xdbc_is_nullable: YES, \
         xdbc_is_autoincrement: false, xdbc_is_generatedcolumn: false}, \
         {column_name: Twice, ordinal_position: 3, xdbc_type_name: INT64, xdbc_nullable: 1, \
         xdbc_is_nullable: YES, xdbc_is_autoincrement: false, xdbc_is_generatedcolumn: true}], \
         table_constraints: [\
         {constraint_name: CK, constraint_type: CHECK, constraint_column_names: []}, \
         {constraint_name: FK, constraint_type: FOREIGN KEY, \
         constraint_column_names: [Id, Region], constraint_column_usage: [\
         {fk_catalog: db, fk_db_schema: s, fk_table: P, fk_column_name: Key}, \
         {fk_catalog: db, fk_db_schema: s, fk_table: P, fk_column_name: Place}]}, \
         {constraint_name: PK, constraint_type: PRIMARY KEY, constraint_column_names: [Id]}]}, \
         {table_name: B, table_type: VIEW, table_columns: [], table_constraints: []}]}, \
         {db_schema_name: s, db_schema_tables: []}]}";
    for (depth, expected) in [
        (ObjectDepth::Catalogs, "{catalog_name: db}"),
        (
            ObjectDepth::Schemas,
            "{catalog_name: db, catalog_db_schemas: [{db_schema_name: }, {db_schema_name: s}]}",
        ),
        (
            ObjectDepth::Tables,
            "{catalog_name: db, catalog_db_schemas: [{db_schema_name: , db_schema_tables: [\
             {table_name: A, table_type: BASE TABLE}, {table_name: B, table_type: VIEW}]}, \
             {db_schema_name: s, db_schema_tables: []}]}",
        ),
        (ObjectDepth::Columns, all),
        (ObjectDepth::All, all),
    ] {
        assert_eq!(objects(depth, &schemas), expected);
    }
    let none = "{catalog_name: db, catalog_db_schemas: []}";
    assert_eq!(objects(ObjectDepth::All, &[]), none);
}
