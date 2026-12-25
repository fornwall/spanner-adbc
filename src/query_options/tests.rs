use super::*;

#[test]
fn unset_options_leave_query_options_out_of_the_request() {
    let builder = google_cloud_spanner::statement::Statement::builder("SELECT 1");
    let statement = QueryOptionsConfig::default()
        .apply_to_statement(builder)
        .build();
    let rendered = format!("{statement:?}");
    assert!(rendered.contains("query_options: None"), "{rendered}");
}
