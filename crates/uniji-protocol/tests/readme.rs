//! The README states the wire version this build speaks.

use uniji_protocol::initialize::protocol_version;

#[test]
fn the_readme_states_the_wire_version_the_crate_speaks() {
    let readme = include_str!("../README.md");
    let stated = format!("wire version **{}**", protocol_version());
    assert!(
        readme.contains(&stated),
        "README.md must say `{stated}`: the wire version moved without it"
    );
}
