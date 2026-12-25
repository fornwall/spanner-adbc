/// cargo-fuzz only knows the targets in the manifest, so CI would never run a harness without one.
#[test]
fn every_fuzz_harness_is_declared() {
    let fuzz = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz");
    let manifest = std::fs::read_to_string(fuzz.join("Cargo.toml")).unwrap();
    for entry in std::fs::read_dir(fuzz.join("fuzz_targets")).unwrap() {
        let file = entry.unwrap().file_name().into_string().unwrap();
        assert!(
            manifest.contains(&format!("path = \"fuzz_targets/{file}\"")),
            "fuzz/Cargo.toml needs a [[bin]] for {file}"
        );
    }
}

/// Run the partition oracle over the checked-in seed corpus, so a corpus/oracle mismatch
/// fails `cargo test --features fuzzing` rather than only a fuzz run.
#[test]
fn partition_seed_corpus_satisfies_the_oracle() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds/partition");
    let mut verdicts = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("seed corpus directory exists") {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap();
        let name = path.file_name().unwrap().to_str().unwrap().to_string();
        verdicts.insert(name, super::decode_partition(&bytes));
    }
    let expected: std::collections::BTreeMap<String, bool> = [
        ("bare-bignum-query-descriptor", false),
        ("enveloped-bad-version", false),
        ("enveloped-bignum-query-descriptor", true),
        ("enveloped-query-descriptor", true),
        ("enveloped-query-with-row-type", true),
    ]
    .into_iter()
    .map(|(name, accepted)| (name.to_string(), accepted))
    .collect();
    assert_eq!(verdicts, expected);
}
