//! `uniji server add` reads a Paseo or Orca pairing link through `uniji-translator pairing-address`.

#![allow(clippy::expect_used)]

use serde_json::Value;
use uniji_cli::translated::pairing_address;

const OFFER: &str = "https://app.paseo.sh/#offer=eyJ2IjoyLCJzZXJ2ZXJJZCI6InNydl9hYmMiLCJkYWVtb25QdWJsaWNLZXlCNjQiOiJBQUVDQXdRRkJnY0lDUW9MREEwT0R4QVJFaE1VRlJZWEdCa2FHeHdkSGg4PSIsInJlbGF5Ijp7ImVuZHBvaW50IjoicmVsYXkucGFzZW8uc2g6NDQzIiwidXNlVGxzIjp0cnVlfX0";

fn translator() -> &'static std::path::Path {
    std::path::Path::new(env!("CARGO_BIN_EXE_uniji-translator"))
}

#[test]
fn a_paseo_link_reads_as_its_relay_address() {
    assert_eq!(
        pairing_address(translator(), OFFER, "paseo-relay://").expect("reads"),
        "paseo-relay://srv_abc@relay.paseo.sh:443"
    );
}

#[test]
fn a_link_that_is_not_a_pairing_is_refused_with_why() {
    let error = pairing_address(translator(), "https://app.paseo.sh/", "paseo-relay://")
        .expect_err("refused");
    assert_eq!(
        format!("{error:#}"),
        "not a Paseo pairing link: `paseo daemon pair` prints one ending in #offer=…"
    );
}

/// The link of the table the Orca crate and the app read too.
fn orca_link(case: &str) -> String {
    let table: Vec<Value> = serde_json::from_str(include_str!(
        "../../uniji-orca/tests/fixtures/pairing-links.json"
    ))
    .expect("the table");
    table
        .iter()
        .find(|row| row["case"] == case)
        .and_then(|row| row["link"].as_str())
        .expect("the case")
        .to_string()
}

#[test]
fn an_orca_link_reads_as_its_hosts_address() {
    assert_eq!(
        pairing_address(
            translator(),
            &orca_link("as orca pair prints it"),
            "orca+ws://"
        )
        .expect("reads"),
        "orca+ws://100.64.0.1:6768"
    );
}

#[test]
fn the_link_of_orcas_phone_app_is_refused_with_the_translators_reason() {
    let error = pairing_address(translator(), &orca_link("Orca's phone app"), "orca+ws://")
        .expect_err("refused");
    assert_eq!(
        format!("{error:#}"),
        uniji_orca::PairingError::PhoneScope.to_string()
    );
}
