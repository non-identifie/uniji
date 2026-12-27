//! `uniji server add` reads a Paseo pairing link through `uniji-translator relay-address`.

use uniji_cli::translated::relay_address;

const OFFER: &str = "https://app.paseo.sh/#offer=eyJ2IjoyLCJzZXJ2ZXJJZCI6InNydl9hYmMiLCJkYWVtb25QdWJsaWNLZXlCNjQiOiJBQUVDQXdRRkJnY0lDUW9MREEwT0R4QVJFaE1VRlJZWEdCa2FHeHdkSGg4PSIsInJlbGF5Ijp7ImVuZHBvaW50IjoicmVsYXkucGFzZW8uc2g6NDQzIiwidXNlVGxzIjp0cnVlfX0";

fn translator() -> &'static std::path::Path {
    std::path::Path::new(env!("CARGO_BIN_EXE_uniji-translator"))
}

#[test]
fn a_pairing_link_reads_as_its_relay_address() {
    assert_eq!(
        relay_address(translator(), OFFER).expect("reads"),
        "paseo-relay://srv_abc@relay.paseo.sh:443"
    );
}

#[test]
fn a_link_that_is_not_a_pairing_is_refused_with_why() {
    let error = relay_address(translator(), "https://app.paseo.sh/").expect_err("refused");
    assert_eq!(
        format!("{error:#}"),
        "not a Paseo pairing link: `paseo daemon pair` prints one ending in #offer=…"
    );
}
