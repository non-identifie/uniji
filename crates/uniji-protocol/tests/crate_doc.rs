//! The crate doc states the wire version this build speaks.

use uniji_protocol::initialize::protocol_version;

/// The leading `//!` block, the one rustdoc and the generated README show.
fn crate_doc(source: &str) -> String {
    source
        .lines()
        .skip_while(|line| !line.starts_with("//!"))
        .map_while(|line| line.strip_prefix("//!"))
        .map(|rest| rest.strip_prefix(' ').unwrap_or(rest))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn the_crate_doc_states_the_wire_version_the_crate_speaks() {
    let doc = crate_doc(include_str!("../src/lib.rs"));
    let stated = format!("wire version **{}**", protocol_version());
    assert!(
        doc.contains(&stated),
        "src/lib.rs must say `{stated}` in its crate doc: the wire version moved without it"
    );
}

#[test]
fn a_statement_below_the_crate_doc_is_not_read() {
    let doc = crate_doc("//! The crate.\n\n// wire version **0.1.0**\n");
    assert!(!doc.contains("wire version"));
}

#[test]
fn a_doc_line_with_no_space_after_its_marker_is_read() {
    let doc = crate_doc("//! The crate.\n//!wire version **0.1.0**\n");
    assert!(doc.contains("wire version **0.1.0**"));
}
