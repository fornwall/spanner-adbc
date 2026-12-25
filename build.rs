//! Reads the `arrow-array` version from `Cargo.lock` for ADBC `DriverArrowVersion`, because Arrow
//! exports no version constant.

fn main() {
    println!("cargo::rerun-if-changed=Cargo.lock");
    let lock = std::fs::read_to_string("Cargo.lock").unwrap_or_default();
    let version = lock
        .lines()
        .skip_while(|line| *line != "name = \"arrow-array\"")
        .nth(1)
        .and_then(|line| line.split('"').nth(1))
        .unwrap_or("unknown");
    println!("cargo::rustc-env=SPANNER_ADBC_ARROW_VERSION={version}");
}
