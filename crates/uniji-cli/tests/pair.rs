//! `uniji pair`, `uniji device` and `uniji translator rotate-token`: the link a device
//! pairs from, the devices paired, and replacing a translator's token.

use std::net::Ipv4Addr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use uniji_cli::pair::{self, Secret};
use uniji_server::devices::{DEVICES_FILE, DeviceStore};
use uniji_server::listener_token::{ListenerToken, TOKEN_FILE};

#[test]
fn a_link_round_trips_its_values() {
    let link = pair::pairing_link(
        "wss://desk.tail-net.ts.net/x?y#z",
        Secret::Token("ab12"),
        Some("Mac & co"),
    );
    assert_eq!(
        link,
        "uniji://server/add?kind=uniji\
         &address=wss%3A%2F%2Fdesk.tail-net.ts.net%2Fx%3Fy%23z\
         &token=ab12&name=Mac%20%26%20co"
    );
}

#[test]
fn pairing_link_carries_a_code() {
    assert_eq!(
        pair::pairing_link("ws://h:1", Secret::Code("ABCD234567"), None),
        "uniji://server/add?kind=uniji&address=ws%3A%2F%2Fh%3A1&code=ABCD234567"
    );
}

#[test]
fn pair_for_the_daemon_prints_a_code_not_a_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = dir.path().join(DEVICES_FILE);
    let printed = print_code(&store, "ws://127.0.0.1:8420", Some("desk"), false).out;
    let link = printed.lines().next().expect("a link");
    assert!(link.contains("&code="), "{link}");
    assert!(!link.contains("token="), "{link}");
    assert!(link.ends_with("&name=desk"), "{link}");
    assert!(printed.contains("good once, for 5 minutes"), "{printed}");
    assert!(!dir.path().join(TOKEN_FILE).exists());
    let code = link
        .split("&code=")
        .nth(1)
        .and_then(|rest| rest.split('&').next())
        .expect("a code");
    let devices = DeviceStore::open(&store).expect("opens");
    assert!(
        devices
            .redeem(code, "phone", None, Ipv4Addr::LOCALHOST.into())
            .expect("reads")
            .is_some()
    );
}

#[test]
fn pair_for_the_daemon_refuses_an_address_before_minting() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut out, mut err) = (Vec::new(), Vec::new());
    pair::print_code(
        &dir.path().join(DEVICES_FILE),
        "desk:8420",
        None,
        false,
        &mut out,
        &mut err,
    )
    .expect_err("refused");
    assert_eq!((out, err), (Vec::<u8>::new(), Vec::<u8>::new()));
    assert!(!dir.path().join(DEVICES_FILE).exists());
}

#[test]
fn a_device_name_is_listed_without_its_escapes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DEVICES_FILE);
    DeviceStore::open(&path)
        .expect("opens")
        .provision("phone\x1b[2J", "t-phone")
        .expect("provisions");
    let mut listed = Vec::new();
    pair::list_devices(&path, false, &mut listed).expect("lists");
    let listed = String::from_utf8(listed).expect("utf-8");
    assert!(!listed.contains('\x1b'), "{listed}");
    assert!(listed.contains("phone\\x1b[2J"), "{listed}");
}

#[test]
fn devices_lists_and_revokes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DEVICES_FILE);
    let mut empty = Vec::new();
    pair::list_devices(&path, false, &mut empty).expect("lists");
    assert_eq!(
        String::from_utf8(empty).expect("utf-8"),
        "no paired devices\n"
    );

    let store = DeviceStore::open(&path).expect("opens");
    let phone = store.provision("phone", "t-phone").expect("provisions");
    let mac = store.provision("mac", "t-mac").expect("provisions");
    let mut listed = Vec::new();
    pair::list_devices(&path, false, &mut listed).expect("lists");
    let listed = String::from_utf8(listed).expect("utf-8");
    assert!(
        listed.contains(&phone.to_string()) && listed.contains(&mac.to_string()),
        "{listed}"
    );
    assert!(listed.contains("never"), "{listed}");
    assert!(!listed.contains("t-phone"), "{listed}");

    let mut revoked = Vec::new();
    pair::revoke_device(&path, "phone", &mut revoked).expect("revokes");
    let revoked = String::from_utf8(revoked).expect("utf-8");
    assert!(
        revoked.starts_with(&format!("revoked phone ({phone})")),
        "{revoked}"
    );
    assert_eq!(store.list().expect("lists").len(), 1);

    let unknown = pair::revoke_device(&path, "tablet", &mut Vec::new()).expect_err("unknown");
    assert!(unknown.to_string().contains("tablet"), "{unknown}");
}

#[test]
fn an_address_without_a_ws_scheme_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut out = Vec::new();
    let refused = pair::print(&dir.path().join(TOKEN_FILE), "desk:8420", None, &mut out)
        .expect_err("refused");
    assert!(refused.to_string().contains("ws://"), "{refused}");
    assert_eq!(out, Vec::<u8>::new());
}

#[test]
fn an_address_with_no_host_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    for address in [
        "ws://",
        "wss://",
        "ws://:8420",
        "ws:///path",
        "wss://[]:443",
        "wss://[::1",
        "ws://me@:1",
    ] {
        let mut out = Vec::new();
        let refused =
            pair::print(&dir.path().join(TOKEN_FILE), address, None, &mut out).expect_err(address);
        assert!(refused.to_string().contains("HOST"), "{address}: {refused}");
        assert_eq!(out, Vec::<u8>::new(), "{address}");
    }
}

#[test]
fn pair_prints_a_link_then_a_qr() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(TOKEN_FILE);
    let mut out = Vec::new();
    pair::print(&path, "ws://127.0.0.1:8420", None, &mut out).expect("prints");
    let printed = String::from_utf8(out).expect("utf-8");
    let mut lines = printed.lines();
    let token = ListenerToken::ensure(&path)
        .expect("minted")
        .read()
        .expect("reads");
    assert_eq!(
        lines.next(),
        Some(pair::pairing_link("ws://127.0.0.1:8420", Secret::Token(&token), None).as_str())
    );
    let qr: Vec<&str> = lines.collect();
    assert!(qr.len() > 10, "a QR code follows the link");
    assert!(
        qr.iter()
            .all(|line| line.chars().all(|c| " █▀▄".contains(c))),
        "{printed}"
    );
    let mode = std::fs::metadata(&path)
        .expect("exists")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[test]
fn rotate_token_never_prints_the_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(TOKEN_FILE);
    let before = ListenerToken::ensure(&path)
        .expect("mints")
        .read()
        .expect("reads");
    let mut out = Vec::new();
    pair::rotate(&path, "relay pair", &mut out).expect("rotates");
    let after = ListenerToken::ensure(&path)
        .expect("kept")
        .read()
        .expect("reads");
    let printed = String::from_utf8(out).expect("utf-8");
    assert_ne!(before, after);
    assert!(!printed.contains(&after), "{printed}");
    assert!(printed.contains("`relay pair`"), "{printed}");
    assert!(
        printed.contains("restart"),
        "open connections survive: {printed}"
    );
}

struct Printed {
    out: String,
    err: String,
}

fn print_code(store: &Path, address: &str, name: Option<&str>, json: bool) -> Printed {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    pair::print_code(store, address, name, json, &mut out, &mut err).expect("prints");
    Printed {
        out: String::from_utf8(out).expect("utf-8"),
        err: String::from_utf8(err).expect("utf-8"),
    }
}

fn printed_for(address: &str, json: bool) -> Printed {
    let dir = tempfile::tempdir().expect("tempdir");
    print_code(&dir.path().join(DEVICES_FILE), address, None, json)
}

const OPERATOR_NOTICE: &str = "this device will be able to run agents and read files as you until \
                               `uniji device revoke` takes it back\n";

#[test]
fn pair_says_on_standard_error_what_the_device_will_hold() {
    for json in [false, true] {
        let printed = printed_for("ws://127.0.0.1:8420", json);
        assert_eq!(printed.err, OPERATOR_NOTICE);
    }
}

#[test]
fn pair_prints_the_link_the_qr_the_two_values_and_the_lifetime_alone_on_standard_output() {
    let printed = printed_for("ws://192.168.1.20:8420", false);
    let mut lines = printed.out.lines();
    assert!(
        lines
            .next()
            .is_some_and(|link| link.starts_with("uniji://"))
    );
    assert_eq!(lines.next_back(), Some("good once, for 5 minutes"));
    assert!(
        lines
            .next_back()
            .is_some_and(|line| line.starts_with("Code"))
    );
    assert!(
        lines
            .next_back()
            .is_some_and(|line| line.starts_with("Address"))
    );
    let qr: Vec<&str> = lines.collect();
    assert!(qr.len() > 10, "{}", printed.out);
    assert!(
        qr.iter()
            .all(|line| line.chars().all(|c| " █▀▄".contains(c))),
        "{}",
        printed.out
    );
}

#[test]
fn pair_prints_the_address_and_the_code_the_form_asks_for() {
    for address in ["ws://[::1]:8420", "wss://desk.tail.ts.net"] {
        let out = printed_for(address, false).out;
        let code = out
            .lines()
            .next()
            .and_then(|link| link.split_once("&code="))
            .map(|(_, code)| code)
            .expect("a code in the link");
        let value = |label: &str| {
            out.lines()
                .find_map(|line| line.strip_prefix(label))
                .map(str::trim)
        };
        assert_eq!(value("Address "), Some(address), "{out}");
        assert_eq!(value("Code "), Some(code), "{out}");
    }
}

#[test]
fn pair_warns_of_cleartext_only_off_loopback_and_off_the_tailnet() {
    for address in [
        "ws://192.168.1.20:8420",
        "ws://desk.local:8420",
        "WS://example.com",
        "ws://[2001:db8::1]:8420",
    ] {
        for json in [false, true] {
            let err = printed_for(address, json).err;
            assert!(err.contains("unencrypted"), "{address}: {err}");
        }
    }
    for address in [
        "ws://127.0.0.1:8420",
        "ws://localhost:8420",
        "ws://[::1]:8420",
        "ws://100.101.102.103:8420",
        "ws://[fd7a:115c:a1e0::1]:8420",
        "ws://desk.tail-net.ts.net:8420",
        "wss://example.com",
    ] {
        let err = printed_for(address, false).err;
        assert!(!err.contains("unencrypted"), "{address}: {err}");
    }
}

#[test]
fn pair_as_json_prints_the_link_and_its_lifetime_alone() {
    let printed = printed_for("ws://192.168.1.20:8420", true);
    let printed: serde_json::Value = serde_json::from_str(&printed.out).expect("one JSON document");
    let link = printed["link"].as_str().expect("a link");
    assert!(link.starts_with("uniji://server/add?"), "{link}");
    assert!(link.contains("&code="), "{link}");
    assert_eq!(printed["validForSecs"], 300);
    assert_eq!(printed.as_object().map(serde_json::Map::len), Some(2));
}

#[test]
fn devices_as_json_lists_each_device_without_its_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DEVICES_FILE);
    let phone = DeviceStore::open(&path)
        .expect("opens")
        .provision("phone", "t-phone")
        .expect("provisions");
    let mut out = Vec::new();
    pair::list_devices(&path, true, &mut out).expect("lists");
    let printed: serde_json::Value = serde_json::from_slice(&out).expect("one JSON document");
    let device = &printed["devices"][0];
    assert_eq!(device["id"], phone.to_string());
    assert_eq!(device["name"], "phone");
    assert_eq!(device["lastSeen"], serde_json::Value::Null);
    assert!(device["pairedAt"].is_u64(), "{printed}");
    assert!(!String::from_utf8_lossy(&out).contains("t-phone"));
}
