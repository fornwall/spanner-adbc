use super::*;
use adbc_core::error::Status;
use google_cloud_spanner::model::directed_read_options::replica_selection::Type::{
    ReadOnly, ReadWrite, Unspecified,
};

fn selections(list: &[(&str, Type)]) -> Vec<ReplicaSelection> {
    let selection = |(location, kind): &(&str, Type)| {
        let selection = ReplicaSelection::new().set_location(*location);
        selection.set_type(kind.clone())
    };
    list.iter().map(selection).collect()
}

#[test]
fn a_selection_includes_or_excludes_replicas() {
    for (value, replicas, auto_failover_disabled) in [
        ("include:a", &[("a", Unspecified)][..], false),
        (
            "include:a:read_only,b:read_write",
            &[("a", ReadOnly), ("b", ReadWrite)],
            false,
        ),
        (
            "  include : a : read_only , b : any  ",
            &[("a", ReadOnly), ("b", Unspecified)],
            false,
        ),
        ("include::read_only", &[("", ReadOnly)], false),
        (
            "include:a;auto_failover_disabled",
            &[("a", Unspecified)],
            true,
        ),
        ("include ; auto_failover_disabled ", &[], true),
    ] {
        let included = IncludeReplicas::new()
            .set_replica_selections(selections(replicas))
            .set_auto_failover_disabled(auto_failover_disabled);
        let expected = Replicas::IncludeReplicas(Box::new(included));
        assert_eq!(parse(value).unwrap().replicas, Some(expected), "{value}");
    }
    let excluded = ExcludeReplicas::new().set_replica_selections(selections(&[("a", Unspecified)]));
    let expected = Replicas::ExcludeReplicas(Box::new(excluded));
    assert_eq!(parse("exclude:a").unwrap().replicas, Some(expected));
}

#[test]
fn a_refused_selection_names_the_problem() {
    for (value, problem) in [
        ("", "unknown mode \"\""),
        ("INCLUDE:a", "unknown mode \"INCLUDE\""),
        ("include", "no replica selection"),
        ("exclude", "no replica selection"),
        ("include:", "empty replica selection"),
        ("include:a,", "empty replica selection"),
        ("include:a:READ_ONLY", "unknown replica type \"READ_ONLY\""),
        ("include::", "unknown replica type \"\""),
        (
            "include::any",
            "names neither a location nor a replica type",
        ),
        (
            "exclude:a;auto_failover_disabled",
            "only valid with \"include\"",
        ),
        ("include:a;wat", "unknown flag \"wat\""),
    ] {
        let error = parse(value).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        let message = error.message;
        assert!(
            message.starts_with("option spanner.directed_read: "),
            "{message}"
        );
        assert!(message.contains(problem), "{message}");
        assert!(message.ends_with(&format!(" in {value:?}")), "{message}");
    }
}
