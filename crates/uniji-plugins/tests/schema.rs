//! `crates/uniji-plugins/schema/` is the plugin surface's part of the wire, written beside the
//! protocol's schema and referring into it. Regenerate with
//! `UPDATE_SCHEMA=1 cargo test -p uniji-plugins --test integration schema::`.

#[path = "../../uniji-protocol/tests/support/schema.rs"]
mod schema_doc;

use std::path::PathBuf;

use schema_doc::{Extension, empty_object, generator, meta_key, paramless_request, push, request};
use serde_json::Value;
use uniji_daemon::agent_plugins::{LIST_PLUGINS, ListPluginsResponse};
use uniji_plugins::PLUGINS_KEY;
use uniji_plugins::wire::{
    self as plugin, CommandInvokedNotification, CommandsChangedNotification, ControlInvokedRequest,
    ControlInvokedResponse, HookEventNotification, HookEventRequest, HookEventResponse,
    InvokeCommandRequest, InvokeCommandResponse, InvokeControlRequest, InvokeControlResponse,
    ItemReference, ListCommandsResponse, PublishItemsRequest, PublishItemsResponse,
    PushInstallCapability, PushInstallRequest, PushInstallResponse, RegisterCommandsRequest,
    RegisterCommandsResponse, RegisterHooksRequest, RegisterHooksResponse, RequestAttentionRequest,
    RequestAttentionResponse, SessionItems, SubscribeHooksRequest, SubscribeHooksResponse,
};

const REGENERATE: &str = "UPDATE_SCHEMA=1 cargo test -p uniji-plugins --test integration schema::";
const PROTOCOL_REF: &str = "../../uniji-protocol/schema/";

fn own_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn protocol_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../uniji-protocol/schema")
}

fn generate() -> (Value, Value) {
    let mut g = generator();
    let methods = vec![
        paramless_request::<ListCommandsResponse>(&mut g, plugin::method::LIST_COMMANDS),
        request::<InvokeCommandRequest, InvokeCommandResponse>(
            &mut g,
            plugin::method::INVOKE_COMMAND,
        ),
        request::<SubscribeHooksRequest, SubscribeHooksResponse>(
            &mut g,
            plugin::method::SUBSCRIBE_HOOKS,
        ),
        request::<RegisterCommandsRequest, RegisterCommandsResponse>(
            &mut g,
            plugin::method::REGISTER_COMMANDS,
        ),
        request::<RegisterHooksRequest, RegisterHooksResponse>(
            &mut g,
            plugin::method::REGISTER_HOOKS,
        ),
        request::<RequestAttentionRequest, RequestAttentionResponse>(
            &mut g,
            plugin::method::REQUEST_ATTENTION,
        ),
        request::<PublishItemsRequest, PublishItemsResponse>(&mut g, plugin::method::PUBLISH_ITEMS),
        request::<InvokeControlRequest, InvokeControlResponse>(
            &mut g,
            plugin::method::INVOKE_CONTROL,
        ),
        request::<ControlInvokedRequest, ControlInvokedResponse>(
            &mut g,
            plugin::method::CONTROL_INVOKED,
        ),
        request::<HookEventRequest, HookEventResponse>(&mut g, plugin::method::HOOK_EVENT),
        request::<PushInstallRequest, PushInstallResponse>(&mut g, plugin::method::PUSH_INSTALL),
        paramless_request::<ListPluginsResponse>(&mut g, LIST_PLUGINS),
    ];
    let notifications = vec![
        push::<CommandsChangedNotification>(&mut g, plugin::notification::COMMANDS_CHANGED),
        push::<HookEventNotification>(&mut g, plugin::notification::HOOK_EVENT),
        push::<CommandInvokedNotification>(&mut g, plugin::notification::COMMAND_INVOKED),
    ];
    let meta_keys = vec![
        empty_object(PLUGINS_KEY, &["InitializeResponse"], "capabilities._meta"),
        meta_key::<SessionItems>(&mut g, plugin::ITEMS_KEY, &["SessionInfo"], "_meta"),
        meta_key::<ItemReference>(&mut g, plugin::ITEM_KEY, &["Reference"], "_meta"),
        meta_key::<PushInstallCapability>(
            &mut g,
            plugin::PUSH_INSTALL_KEY,
            &["InitializeResponse"],
            "capabilities._meta",
        ),
    ];
    schema_doc::extension_documents(
        g,
        &methods,
        &notifications,
        meta_keys,
        &Extension {
            protocol_dir: &protocol_dir(),
            protocol_ref: PROTOCOL_REF,
            title: "plugins",
            description: "Experimental: nothing here is promised between versions. The plugin surface's methods, notifications and key, served \
                beside the Uniji protocol by a server that advertises sh.uniji/plugins, or \
                sh.uniji/pushInstall for _sh.uniji/push/install. A type the protocol defines is referred to in its schema.json or acp.json.",
        },
    )
}

#[test]
fn the_checked_in_schema_matches_the_types() {
    let (schema, meta) = generate();
    schema_doc::write_or_check(
        &own_dir().join("schema"),
        &[
            ("schema.json", schema_doc::render(&schema)),
            ("meta.json", schema_doc::render(&meta)),
        ],
        REGENERATE,
    );
}

#[test]
fn the_server_that_installs_its_push_companion_uses_the_names_here() {
    assert_eq!(
        uniji_hermes::hub::PUSH_INSTALL,
        plugin::method::PUSH_INSTALL
    );
    assert_eq!(
        uniji_hermes::hub::PUSH_INSTALL_KEY,
        plugin::PUSH_INSTALL_KEY
    );
}

#[test]
fn every_reference_resolves() {
    let (schema, meta) = generate();
    let references = schema_doc::resolved_references(&schema, &meta, &protocol_dir(), PROTOCOL_REF);
    assert!(
        references.iter().any(|r| r.contains("schema.json")),
        "nothing refers into the protocol's schema.json"
    );
}

#[test]
fn meta_names_every_plugin_method_and_notification() {
    let (_, meta) = generate();
    let source = include_str!("../src/wire.rs");
    for (module, table) in [("method", "methods"), ("notification", "notifications")] {
        let names = source
            .split(&format!("pub mod {module} {{"))
            .nth(1)
            .and_then(|rest| rest.split("\n}").next())
            .expect("the module is in the plugin wire types");
        let declared = schema_doc::declared_names(names);
        assert!(declared.len() >= 3, "read {declared:?}");
        for name in declared {
            assert!(
                meta[table].get(name).is_some(),
                "`{name}` has no entry in meta.json"
            );
        }
    }
}
