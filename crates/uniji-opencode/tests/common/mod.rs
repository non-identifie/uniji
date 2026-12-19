//! A hub against a fake server answering the fixture's pages.

use std::sync::Arc;

use serde_json::Value;
use uniji_opencode::testing::FakeOpenCode;
use uniji_opencode::{Hub, Login};

pub(crate) const TOKEN: &str = "1893456000.signature";

pub(crate) fn snapshots() -> insta::Settings {
    let mut settings = insta::Settings::clone_current();
    settings.set_omit_expression(true);
    settings.set_snapshot_path("snapshots");
    settings
}

pub(crate) fn pages() -> Vec<Vec<Value>> {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/sessions.json")).expect("fixture json");
    serde_json::from_value(fixture["pages"].clone()).expect("pages")
}

pub(crate) fn login(fake: &FakeOpenCode, token: &str) -> Login {
    Login {
        url: fake.url(),
        token: token.to_string(),
    }
}

pub(crate) async fn connected() -> (FakeOpenCode, Arc<Hub>) {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_pages(pages());
    let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");
    (fake, hub)
}
