//! `crates/uniji-protocol/schema/` is part of the specification
//! (`docs/protocol/schema.md`); this
//! fails when it drifts from the types. Regenerate with
//! `UPDATE_SCHEMA=1 cargo test -p uniji-protocol --test schema`.

// allow-expect-in-tests covers only `#[test]` functions, and a helper panicking
// is how a test reports a broken fixture.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/schema.rs"]
mod schema_doc;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use agent_client_protocol_schema::v2;
use schema_doc::{
    LOCAL, Shape, all_refs, declared_names, def, empty_object, generator, meta_key, owned_by,
    paramless_request, push, references, render, repoint, repoint_meta_keys, request,
    sort_meta_keys, table,
};
use schemars::SchemaGenerator;
use serde_json::{Map, Value, json};
use uniji_protocol::account::*;
use uniji_protocol::archive::*;
use uniji_protocol::auth::*;
use uniji_protocol::backend::*;
use uniji_protocol::directory::*;
use uniji_protocol::elicitation::*;
use uniji_protocol::entry::*;
use uniji_protocol::file::*;
use uniji_protocol::file_link::*;
use uniji_protocol::initialize::*;
use uniji_protocol::permission::*;
use uniji_protocol::prompt::*;
use uniji_protocol::push::*;
use uniji_protocol::question::{self, ElicitationRequestMeta, PermissionRequestMeta};
use uniji_protocol::sequence::*;
use uniji_protocol::session::*;
use uniji_protocol::session_options::*;
use uniji_protocol::tool_call::*;
use uniji_protocol::update::*;
use uniji_protocol::{method as verbs, notification as pushes};

const REGENERATE: &str = "UPDATE_SCHEMA=1 cargo test -p uniji-protocol --test schema";

fn schema_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("schema")
}

fn checked_in(name: &str) -> Value {
    schema_doc::read_json(&schema_dir().join(name))
}

fn methods(g: &mut SchemaGenerator) -> Vec<Shape> {
    vec![
        request::<InitializeRequest, InitializeResponse>(g, verbs::INITIALIZE),
        request::<ListSessionsRequest, ListSessionsResponse>(g, verbs::LIST_SESSIONS),
        request::<NewSessionRequest, NewSessionResponse>(g, verbs::NEW_SESSION),
        request::<OpenSessionRequest, OpenSessionResponse>(g, verbs::OPEN_SESSION),
        request::<PageRequest, PageResponse>(g, verbs::PAGE),
        request::<SetSessionTitleRequest, SetSessionTitleResponse>(g, verbs::SET_TITLE),
        request::<CloseSessionRequest, CloseSessionResponse>(g, verbs::CLOSE),
        request::<ResumeSessionRequest, ResumeSessionResponse>(g, verbs::RESUME),
        request::<DeleteSessionRequest, DeleteSessionResponse>(g, verbs::DELETE),
        request::<ArchiveSessionRequest, ArchiveSessionResponse>(g, verbs::ARCHIVE),
        request::<UnarchiveSessionRequest, UnarchiveSessionResponse>(g, verbs::UNARCHIVE),
        request::<MarkReadRequest, MarkReadResponse>(g, verbs::MARK_READ),
        request::<SetMarkRequest, SetMarkResponse>(g, verbs::SET_MARK),
        request::<SetParentRequest, SetParentResponse>(g, verbs::SET_PARENT),
        request::<DetachRequest, DetachResponse>(g, verbs::DETACH),
        request::<DismissAttentionRequest, DismissAttentionResponse>(g, verbs::DISMISS_ATTENTION),
        request::<DisarmArchiveRequest, DisarmArchiveResponse>(g, verbs::DISARM_ARCHIVE),
        request::<SessionDiffRequest, SessionDiffResponse>(g, verbs::DIFF),
        request::<SessionReferencesRequest, SessionReferencesResponse>(g, verbs::REFERENCES),
        request::<ExplainRequest, ExplainResponse>(g, verbs::EXPLAIN),
        request::<PushRegisterRequest, PushRegisterResponse>(g, verbs::PUSH_REGISTER),
        request::<PromptRequest, PromptResponse>(g, verbs::PROMPT),
        request::<UploadFileRequest, ContentBlock>(g, verbs::FILE_UPLOAD),
        request::<FetchFileRequest, BlobResourceContents>(g, verbs::FILE_FETCH),
        request::<CancelToolCallRequest, CancelToolCallResponse>(g, verbs::TOOL_CALL_CANCEL),
        request::<CancelTerminalRequest, CancelTerminalResponse>(g, verbs::TERMINAL_CANCEL),
        request::<RewindRequest, RewindResponse>(g, verbs::REWIND),
        request::<RewindSessionRequest, RewindSessionResponse>(g, verbs::SESSION_REWIND),
        request::<ForkSessionRequest, ForkSessionResponse>(g, verbs::FORK),
        request::<RespondPermissionRequest, RespondPermissionResponse>(
            g,
            verbs::PERMISSION_RESPOND,
        ),
        request::<RespondElicitationRequest, RespondElicitationResponse>(
            g,
            verbs::ELICITATION_RESPOND,
        ),
        request::<v2::RequestPermissionRequest, v2::RequestPermissionResponse>(
            g,
            question::REQUEST_PERMISSION,
        ),
        request::<v2::CreateElicitationRequest, CreateElicitationResponse>(
            g,
            question::CREATE_ELICITATION,
        ),
        request::<SetSessionConfigOptionRequest, SetSessionConfigOptionResponse>(
            g,
            verbs::SET_CONFIG_OPTION,
        ),
        request::<SessionOptionsRequest, SessionOptionsResponse>(g, verbs::SESSION_OPTIONS),
        request::<SubscribeRequest, SubscribeResponse>(g, verbs::SUBSCRIBE),
        request::<ListDirectoryRequest, DirectoryListing>(g, verbs::LIST_DIRECTORY),
        paramless_request::<AgentList>(g, verbs::LIST_AGENTS),
        paramless_request::<AccountListResponse>(g, verbs::LIST_ACCOUNTS),
        request::<AgentAuthStatusRequest, AgentAuthStatusResponse>(g, verbs::AUTH_STATUS),
        request::<AgentLoginRequest, AgentLoginResponse>(g, verbs::AUTH_LOGIN),
        request::<AgentLogoutRequest, AgentLogoutResponse>(g, verbs::AUTH_LOGOUT),
    ]
}

fn notifications(g: &mut SchemaGenerator) -> Vec<Shape> {
    vec![
        push::<ClientPresenceNotification>(g, pushes::CLIENT_PRESENCE),
        push::<CancelSessionNotification>(g, pushes::CANCEL),
        push::<SessionUpdateNotification>(g, pushes::SESSION_UPDATE),
        push::<Sequenced<SessionChangedNotification>>(g, pushes::SESSION_CHANGED),
        push::<Sequenced<SessionDeletedNotification>>(g, pushes::SESSION_DELETED),
        push::<TranscriptReplacedNotification>(g, pushes::SESSION_TRANSCRIPT_REPLACED),
        push::<Sequenced<AccountChangedNotification>>(g, pushes::ACCOUNT_CHANGED),
        push::<Sequenced<AccountRemovedNotification>>(g, pushes::ACCOUNT_REMOVED),
        push::<Sequenced<AgentAuthChangedNotification>>(g, pushes::AUTH_CHANGED),
        push::<BackendChangedNotification>(g, pushes::BACKEND_CHANGED),
        push::<AgentList>(g, pushes::AGENTS_CHANGED),
        push::<ServerStoppingNotification>(g, pushes::SERVER_STOPPING),
        push::<PermissionRequestedNotification>(g, pushes::PERMISSION_REQUESTED),
        push::<PermissionResolvedNotification>(g, pushes::PERMISSION_RESOLVED),
        push::<ElicitationRequestedNotification>(g, pushes::ELICITATION_REQUESTED),
        push::<ElicitationResolvedNotification>(g, pushes::ELICITATION_RESOLVED),
        push::<v2::CompleteElicitationNotification>(g, question::COMPLETE_ELICITATION),
    ]
}

fn rewind_keys(g: &mut SchemaGenerator) -> [Value; 2] {
    use uniji_protocol::meta::key;
    [
        meta_key::<SessionRewindMeta>(g, key::SESSION_REWIND, &["RewindSessionRequest"], "_meta"),
        meta_key::<CursorRewindMeta>(
            g,
            key::SESSION_REWIND,
            &["CursorRewindCapabilities"],
            "_meta",
        ),
    ]
}

fn option_keys(g: &mut SchemaGenerator) -> [Value; 2] {
    use uniji_protocol::meta::key;
    [
        meta_key::<SessionOptionsMeta>(
            g,
            key::SESSION_OPTIONS,
            &["SessionOptionsRequest"],
            "_meta",
        ),
        meta_key::<SessionSetConfigOptionMeta>(
            g,
            key::SESSION_SET_CONFIG_OPTION,
            &["SetSessionConfigOptionRequest"],
            "_meta",
        ),
    ]
}

fn form_keys(g: &mut SchemaGenerator) -> Vec<Value> {
    use uniji_protocol::meta::key;
    vec![
        meta_key::<FormMeta>(g, key::FORM, &["ElicitationSchema"], "_meta"),
        meta_key::<PropertyMeta>(g, key::PROPERTY, &["StringPropertySchema"], "_meta"),
        meta_key::<EnumOptionMeta>(g, key::ENUM_OPTION, &["EnumOption"], "_meta"),
    ]
}

fn meta_keys(g: &mut SchemaGenerator) -> Vec<Value> {
    use uniji_protocol::meta::key;
    const PARAMS: &[&str] = &["InitializeRequest"];
    const RESULT: &[&str] = &["InitializeResponse"];
    const CAPS: &str = "capabilities._meta";
    const SESSION: &str = "capabilities.session._meta";
    const UPDATE: &[&str] = &["SessionUpdateNotification"];
    const SEQUENCED: &[&str] = &[
        "SessionUpdateNotification",
        "SessionChangedNotification",
        "SessionDeletedNotification",
    ];
    let mut keys = vec![
        meta_key::<InitializeRequestMeta>(g, key::INITIALIZE, PARAMS, "_meta"),
        meta_key::<InitializeResponseMeta>(g, key::INITIALIZE, RESULT, "_meta"),
        meta_key::<SeqMeta>(g, key::SEQ, SEQUENCED, "_meta"),
        meta_key::<EntryMeta>(g, key::ENTRY, UPDATE, "_meta"),
        meta_key::<UsageMeta>(g, key::USAGE, UPDATE, "update._meta"),
        meta_key::<Vec<AdvertisedAgent>>(g, key::AGENTS, RESULT, CAPS),
        empty_object(key::AGENT_LIST, RESULT, CAPS),
        meta_key::<Vec<AdvertisedBackend>>(g, key::BACKENDS, RESULT, CAPS),
        meta_key::<String>(g, key::HOME, RESULT, CAPS),
        meta_key::<String>(g, key::DEFAULT_CWD, RESULT, CAPS),
        meta_key::<SubscriptionsCapability>(g, key::SUBSCRIPTIONS, RESULT, CAPS),
        meta_key::<UploadCapability>(g, key::UPLOAD, RESULT, CAPS),
        meta_key::<FetchCapability>(g, key::FETCH, RESULT, CAPS),
        meta_key::<UpstreamCapability>(g, key::UPSTREAM, RESULT, CAPS),
        meta_key::<AccountsCapability>(g, key::ACCOUNTS, RESULT, CAPS),
        empty_object(key::AUTH, RESULT, CAPS),
        empty_object(key::DIRECTORIES, RESULT, CAPS),
        meta_key::<PushCapability>(g, key::PUSH, RESULT, CAPS),
        empty_object(key::WORKTREE, RESULT, SESSION),
        empty_object(key::START_KEY, RESULT, SESSION),
        empty_object(key::PAGE, RESULT, SESSION),
        meta_key::<MarkCapability>(g, key::MARK, RESULT, SESSION),
        empty_object(key::PARENT, RESULT, SESSION),
        empty_object(key::ATTENTION, RESULT, SESSION),
        empty_object(key::DIFF, RESULT, SESSION),
        empty_object(key::REFERENCES, RESULT, SESSION),
        empty_object(key::SESSION_OPTIONS, RESULT, SESSION),
        meta_key::<SessionInfoMeta>(g, key::SESSION, &["SessionInfo"], "_meta"),
        meta_key::<SessionNewMeta>(g, key::SESSION_NEW, &["NewSessionRequest"], "_meta"),
        meta_key::<SessionForkMeta>(g, key::SESSION_FORK, &["ForkSessionRequest"], "_meta"),
        meta_key::<SessionForkResponseMeta>(
            g,
            key::SESSION_FORK,
            &["ForkSessionResponse"],
            "_meta",
        ),
        meta_key::<SessionListMeta>(g, key::SESSION_LIST, &["ListSessionsRequest"], "_meta"),
        meta_key::<SessionSetTitleMeta>(
            g,
            key::SESSION_SET_TITLE,
            &["SetSessionTitleRequest", "GenerateTitleRequest"],
            "_meta",
        ),
        empty_object(key::GENERATE_TITLE, RESULT, SESSION),
        meta_key::<SessionListResponseMeta>(
            g,
            key::SESSION_LIST,
            &["ListSessionsResponse"],
            "_meta",
        ),
        meta_key::<ToolCallMeta>(g, key::TOOL_CALL, &["ToolCallUpdate"], "_meta"),
        meta_key::<PromptMeta>(g, key::PROMPT, &["PromptRequest"], "_meta"),
        meta_key::<MessageMeta>(
            g,
            key::MESSAGE,
            &[
                "AgentMessage",
                "AgentThought",
                "UserMessage",
                "PromptRequest",
            ],
            "_meta",
        ),
        meta_key::<ResourceMeta>(g, key::RESOURCE, &["BlobResourceContents"], "_meta"),
        meta_key::<LocationMeta>(g, key::LOCATION, &["ToolCallLocation"], "_meta"),
        meta_key::<DiffChangeMeta>(g, key::DIFF_CHANGE, &["DiffChange"], "_meta"),
        meta_key::<ChoiceMeta>(g, key::CHOICE, &["SessionConfigSelectOption"], "_meta"),
        meta_key::<OptionMeta>(g, key::OPTION, &["SessionConfigOption"], "_meta"),
        meta_key::<MediaMeta>(g, key::MEDIA, &["ResourceLink"], "_meta"),
        meta_key::<PermissionRequestMeta>(
            g,
            key::PERMISSION,
            &["RequestPermissionRequest"],
            "_meta",
        ),
        meta_key::<ElicitationRequestMeta>(
            g,
            key::ELICITATION,
            &["CreateElicitationRequest"],
            "_meta",
        ),
    ];
    keys.extend(form_keys(g));
    keys.extend(rewind_keys(g));
    keys.extend(option_keys(g));
    keys.extend(archive_keys(g));
    sort_meta_keys(&mut keys);
    keys
}

fn archive_keys(g: &mut SchemaGenerator) -> Vec<Value> {
    use uniji_protocol::meta::key;
    const RESULT: &[&str] = &["InitializeResponse"];
    const SESSION: &str = "capabilities.session._meta";
    let _ = g.subschema_for::<GenerateTitleRequest>();
    vec![
        empty_object(key::ARCHIVE_FORCE, RESULT, SESSION),
        empty_object(key::PENDING_ARCHIVE, RESULT, SESSION),
        meta_key::<SessionArchiveMeta>(
            g,
            key::SESSION_ARCHIVE,
            &["ArchiveSessionRequest"],
            "_meta",
        ),
        meta_key::<SessionArchiveResponseMeta>(
            g,
            key::SESSION_ARCHIVE,
            &["ArchiveSessionResponse"],
            "_meta",
        ),
    ]
}

fn acp_definitions() -> BTreeMap<String, Value> {
    let mut g = generator();
    g.subschema_for::<v2::AgentRequest>();
    g.subschema_for::<v2::ClientResponse>();
    g.subschema_for::<v2::AgentNotification>();
    g.subschema_for::<v2::ClientRequest>();
    g.subschema_for::<v2::AgentResponse>();
    g.subschema_for::<v2::ClientNotification>();
    g.take_definitions(true).into_iter().collect()
}

/// ACP's v2 schema as the crate Uniji builds against defines it, for reading beside Uniji's.
fn acp_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "agent-client-protocol",
        "description": "ACP's v2 types, generated from the agent-client-protocol-schema \
            crate Uniji builds against. schema.json refers here for every type it \
            carries as ACP defines it.",
        "$defs": acp_definitions(),
    })
}

fn acp_method_names() -> BTreeSet<String> {
    [
        serde_json::to_value(v2::AGENT_METHOD_NAMES),
        serde_json::to_value(v2::CLIENT_METHOD_NAMES),
    ]
    .into_iter()
    .flat_map(|names| match names.expect("ACP's method names serialize") {
        Value::Object(names) => names.into_values().collect(),
        _ => Vec::new(),
    })
    .filter_map(|name| name.as_str().map(str::to_owned))
    .collect()
}

/// Each `$defs` entry standing where ACP has a type of its own, mapped to that type's
/// name: a payload of a method ACP also names, an ACP name carrying other content, or
/// what a same-named field of a paired type refers to on each side.
fn acp_counterparts<'a>(
    defs: &BTreeMap<String, Value>,
    acp: &BTreeMap<String, Value>,
    owned: &BTreeSet<String>,
    shapes: impl Iterator<Item = &'a Shape>,
) -> BTreeMap<String, String> {
    let acp_verbs = acp_method_names();
    let acp_payload = |verb: &str, result: bool| {
        acp.iter()
            .find(|(name, schema)| {
                schema["x-method"] == verb && name.ends_with("Response") == result
            })
            .map(|(name, _)| name.clone())
    };
    let mut todo: Vec<(String, String)> = Vec::new();
    for shape in shapes.filter(|shape| acp_verbs.contains(shape.name)) {
        let roles = [(&shape.params, false), (&shape.result, true)];
        for (ours, result) in roles {
            if let (Some(ours), Some(theirs)) = (ours, acp_payload(shape.name, result)) {
                todo.push((ours.clone(), theirs));
            }
        }
    }
    todo.extend(
        defs.keys()
            .filter(|name| acp.contains_key(*name))
            .map(|name| (name.clone(), name.clone())),
    );
    todo.reverse();

    let mut found = BTreeMap::new();
    while let Some((ours, theirs)) = todo.pop() {
        let (Some(our_def), Some(their_def)) = (defs.get(&ours), acp.get(&theirs)) else {
            continue;
        };
        if owned.contains(&ours) || found.contains_key(&ours) {
            continue;
        }
        if let (Some(our_fields), Some(their_fields)) = (
            our_def["properties"].as_object(),
            their_def["properties"].as_object(),
        ) {
            for (field, ours) in our_fields {
                if let (Some(ours), Some(theirs)) =
                    (sole_ref(ours), their_fields.get(field).and_then(sole_ref))
                {
                    todo.push((ours, theirs));
                }
            }
        }
        found.insert(ours, theirs);
    }
    found
}

/// The one `$defs` entry a field refers to, directly, as array items or beside `null`.
fn sole_ref(field: &Value) -> Option<String> {
    let reference = |value: &Value| {
        value["$ref"]
            .as_str()
            .map(|r| r.trim_start_matches(LOCAL).to_owned())
    };
    if let Some(name) = reference(field).or_else(|| reference(&field["items"])) {
        return Some(name);
    }
    let variants: Vec<&Value> = field["anyOf"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|variant| variant["type"] != "null")
        .collect();
    match variants.as_slice() {
        [only] => reference(only),
        _ => None,
    }
}

/// Where schema.json refers for a type ACP owns.
const ACP_DOC: &str = "acp.json#/$defs/";

fn reference_to(name: &str, owned: &BTreeSet<String>) -> String {
    let document = if owned.contains(name) { ACP_DOC } else { LOCAL };
    format!("{document}{name}")
}

fn generate() -> (Value, Value) {
    let mut g = generator();
    let methods = methods(&mut g);
    let notifications = notifications(&mut g);
    // Reached through the open capabilities map or an error, never a params type.
    def::<uniji_protocol::RpcError>(&mut g);
    def::<AdvertisedAgent>(&mut g);
    def::<SubscriptionsCapability>(&mut g);
    def::<UploadCapability>(&mut g);
    def::<UpstreamCapability>(&mut g);
    def::<AccountsCapability>(&mut g);
    let mut meta_keys = Value::from(meta_keys(&mut g));

    let mut defs: BTreeMap<String, Value> = g.take_definitions(true).into_iter().collect();
    let acp = acp_definitions();
    let owned = owned_by(&defs, &acp);
    let acp_counterparts =
        acp_counterparts(&defs, &acp, &owned, methods.iter().chain(&notifications));
    defs.retain(|name, _| !owned.contains(name));
    let reference = |name: &str| reference_to(name, &owned);
    for def in defs.values_mut() {
        repoint(def, &reference);
    }
    repoint_meta_keys(&mut meta_keys, &reference);
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "uniji-protocol",
        "description": "Every params and result type on the Uniji protocol wire. \
            The protocol is a draft while its version is 0.x: any surface may break \
            when the minor moves. docs/protocol/ is the specification; meta.json \
            names the method or notification each definition belongs to and the \
            protocol version.",
        "$defs": defs,
    });

    let methods = table(&methods, true, &reference);
    let notifications = table(&notifications, false, &reference);
    let acp = acp_method_names();
    let acp_methods: BTreeSet<&String> = methods
        .keys()
        .chain(notifications.keys())
        .filter(|name| acp.contains(*name))
        .collect();
    let meta = json!({
        "protocol_version": protocol_version().to_string(),
        "methods": methods,
        "notifications": notifications,
        "acp_methods": acp_methods,
        "acp_counterparts": acp_counterparts,
        "meta_keys": meta_keys,
    });
    (schema, meta)
}

#[test]
fn the_checked_in_schema_matches_the_types() {
    let (schema, meta) = generate();
    schema_doc::write_or_check(
        &schema_dir(),
        &[
            ("schema.json", render(&schema)),
            ("meta.json", render(&meta)),
            ("acp.json", render(&acp_schema())),
        ],
        REGENERATE,
    );
}

#[test]
fn the_types_acp_owns_live_in_its_document() {
    let (schema, _) = generate();
    let defs = schema["$defs"].as_object().expect("a $defs object");
    let refs = all_refs(&schema);
    for standard in ["ContentBlock", "ToolCallUpdate"] {
        assert!(
            refs.contains(&format!("{ACP_DOC}{standard}")),
            "nothing refers to `{standard}` in acp.json"
        );
    }
    for standard in ["ContentBlock", "ToolCallUpdate", "SessionId"] {
        assert!(
            !defs.contains_key(standard),
            "`{standard}` is ACP's, not a copy"
        );
    }
    for ours in ["SessionState", "SessionInfo"] {
        assert!(defs.contains_key(ours), "`{ours}` is Uniji's");
    }
    for &reused in REUSED {
        assert!(
            !defs.contains_key(reused),
            "`{reused}` is ACP's, not a copy"
        );
    }
}

/// Stand-ins that became ACP's own types.
const REUSED: &[&str] = &[
    "CloseSessionRequest",
    "CloseSessionResponse",
    "DeleteSessionRequest",
    "DeleteSessionResponse",
    "ArchiveSessionRequest",
    "ArchiveSessionResponse",
    "UnarchiveSessionRequest",
    "UnarchiveSessionResponse",
    "SetSessionTitleRequest",
    "SetSessionTitleResponse",
    "CancelSessionRequest",
    "CancelToolCallRequest",
    "CancelToolCallResponse",
    "CancelTerminalRequest",
    "CancelTerminalResponse",
    "NewSessionResponse",
    "PromptResponse",
    "ResumeSessionResponse",
    "SessionOptionsResponse",
    "ForkSessionResponse",
    "InitialSessionConfigOption",
    "PromptRequest",
    "ListSessionsRequest",
    "SessionCapabilities",
    "SessionOptionsCapabilities",
    "InitializeRequest",
    "InitializeResponse",
];

/// Whether `reference` names an entry in schema.json's or acp.json's `$defs`.
fn resolves(reference: &str, defs: &Map<String, Value>, acp: &BTreeMap<String, Value>) -> bool {
    match (
        reference.strip_prefix(ACP_DOC),
        reference.strip_prefix(LOCAL),
    ) {
        (Some(name), _) => acp.contains_key(name),
        (None, Some(name)) => defs.contains_key(name),
        _ => false,
    }
}

#[test]
fn meta_marks_the_methods_acp_also_defines() {
    let (_, meta) = generate();
    let acp: Vec<&str> = meta["acp_methods"]
        .as_array()
        .expect("an acp_methods list")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for shared in [
        "initialize",
        "session/prompt",
        "session/set_config_option",
        "session/update",
    ] {
        assert!(acp.contains(&shared), "ACP defines `{shared}`");
    }
    for ours in ["_sh.uniji/session/rewind", "_sh.uniji/session/changed"] {
        assert!(!acp.contains(&ours), "`{ours}` is Uniji's");
    }
}

/// Each stays Uniji's for a departure in `docs/protocol/departures.md` or its `_meta`.
#[test]
fn every_remaining_stand_in_is_accounted_for() {
    let (_, meta) = generate();
    let remaining: Vec<&str> = meta["acp_counterparts"]
        .as_object()
        .expect("an acp_counterparts map")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        remaining,
        [
            "ForkSessionRequest",
            "ListSessionsResponse",
            "NewSessionRequest",
            "ResumeSessionRequest",
            "SessionInfo",
            "SessionOptionsRequest",
            "SessionUpdateNotification",
        ]
    );
}

#[test]
fn meta_pairs_each_stand_in_with_its_acp_type() {
    let (_, meta) = generate();
    let pairs = meta["acp_counterparts"]
        .as_object()
        .expect("an acp_counterparts map");
    for (ours, theirs) in [
        ("SessionInfo", "SessionInfo"),
        ("NewSessionRequest", "NewSessionRequest"),
    ] {
        assert_eq!(pairs[ours], theirs, "`{ours}` stands in for `{theirs}`");
    }
    for unpaired in ["SetSessionConfigOptionRequest", "ContentBlock"]
        .iter()
        .chain(REUSED)
        .copied()
    {
        assert!(
            !pairs.contains_key(unpaired),
            "`{unpaired}` has no ACP stand-in"
        );
    }
}

#[test]
fn meta_names_every_method_and_notification() {
    let (_, meta) = generate();
    for (module, source, table) in [
        ("method", include_str!("../src/method.rs"), "methods"),
        (
            "notification",
            include_str!("../src/notification.rs"),
            "notifications",
        ),
    ] {
        let table = meta[table].as_object().expect("a table of names");
        let declared = declared_names(source);
        assert!(
            declared.len() >= 10,
            "read only {} `{module}` names",
            declared.len()
        );
        for name in declared {
            assert!(
                table.contains_key(name),
                "`{name}` has no entry in meta.json"
            );
        }
    }
}

fn meta_keys_of(meta: &Value) -> &Vec<Value> {
    meta["meta_keys"].as_array().expect("a meta_keys list")
}

#[test]
fn meta_lists_every_declared_uniji_key() {
    let (_, meta) = generate();
    let listed: BTreeSet<&str> = meta_keys_of(&meta)
        .iter()
        .filter_map(|entry| entry["name"].as_str())
        .collect();
    for key in uniji_protocol::meta::key::ALL {
        assert!(listed.contains(key), "`{key}` has no entry in meta_keys");
    }
}

/// Uniji's own types for ACP's `initialize`, `session/new` and `session/options`.
const ACP_MIRRORS: &[&str] = &[
    "ForkSessionRequest",
    "GenerateTitleRequest",
    "InitializeRequest",
    "InitializeResponse",
    "ListSessionsResponse",
    "NewSessionRequest",
    "SessionInfo",
    "SessionOptionsRequest",
    "SessionUpdateNotification",
];

/// Uniji's own notifications carrying `sh.uniji/seq`, the one key a type of Uniji's own
/// carries (`docs/protocol/extensibility.md`).
const SEQUENCED_NOTIFICATIONS: &[&str] =
    &["SessionChangedNotification", "SessionDeletedNotification"];

#[test]
fn every_meta_key_extends_an_acp_type_or_a_mirror() {
    let (schema, meta) = generate();
    let defs = schema["$defs"].as_object().expect("a $defs object");
    let acp = acp_definitions();
    for entry in meta_keys_of(&meta) {
        let on = entry["on"].as_array().expect("an on list");
        assert!(!on.is_empty(), "{entry}");
        for reference in on.iter().filter_map(Value::as_str) {
            assert!(
                resolves(reference, defs, &acp),
                "`{reference}` does not resolve"
            );
            let sequencing = entry["name"] == uniji_protocol::meta::key::SEQ;
            let allowed = reference.strip_prefix(LOCAL).is_some_and(|name| {
                ACP_MIRRORS.contains(&name)
                    || (sequencing && SEQUENCED_NOTIFICATIONS.contains(&name))
            });
            assert!(
                reference.starts_with(ACP_DOC) || allowed,
                "`{reference}` is neither ACP's nor a mirror of an ACP type"
            );
        }
        let at = entry["at"].as_str().expect("an at path");
        assert!(at.ends_with("_meta"), "{entry}");
    }
}

#[test]
fn every_reference_resolves() {
    let (schema, meta) = generate();
    let defs = schema["$defs"].as_object().expect("a $defs object");
    let acp = acp_definitions();
    let references = references(&schema, &meta);
    for reference in &references {
        assert!(
            resolves(reference, defs, &acp),
            "`{reference}` does not resolve"
        );
    }
    assert!(
        references.len() >= 170,
        "only {} references",
        references.len()
    );
}

#[test]
fn every_uniji_method_is_namespaced() {
    let meta = checked_in("meta.json");
    let acp: BTreeSet<&str> = meta["acp_methods"]
        .as_array()
        .expect("an acp_methods list")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for table in ["methods", "notifications"] {
        for name in meta[table].as_object().expect("a table of names").keys() {
            assert!(
                acp.contains(name.as_str()) || name.starts_with("_sh.uniji/"),
                "`{name}` is Uniji's and not in the `_sh.uniji/` form"
            );
        }
    }
}

fn snake_case_members(value: &Value, into: &mut BTreeSet<String>) {
    match value {
        Value::Object(map) => {
            if let Some(Value::Object(properties)) = map.get("properties") {
                into.extend(
                    properties
                        .keys()
                        .filter(|key| !key.starts_with('_') && key.contains('_'))
                        .cloned(),
                );
            }
            map.values()
                .for_each(|child| snake_case_members(child, into));
        }
        Value::Array(items) => items
            .iter()
            .for_each(|child| snake_case_members(child, into)),
        _ => {}
    }
}

#[test]
fn no_member_is_snake_case() {
    let schema = checked_in("schema.json");
    let defs = schema["$defs"].as_object().expect("a $defs table");
    for (name, def) in defs {
        let mut members = BTreeSet::new();
        snake_case_members(def, &mut members);
        assert!(
            members.is_empty(),
            "`{name}` has snake_case members: {members:?}"
        );
    }
}

/// Root members of our `$defs[ours]` that ACP's `acp` type does not define.
fn uniji_roots(ours: &str, acp: &str) -> Vec<String> {
    let (schema, _) = generate();
    let acp_defs = acp_definitions();
    let properties = |def: &Value| -> BTreeSet<String> {
        def["properties"]
            .as_object()
            .map(|members| members.keys().cloned().collect())
            .unwrap_or_default()
    };
    let ours_def = schema["$defs"]
        .get(ours)
        .unwrap_or_else(|| panic!("`{ours}` is not in $defs"));
    let acp_def = acp_defs
        .get(acp)
        .unwrap_or_else(|| panic!("`{acp}` is not ACP's"));
    let acps = properties(acp_def);
    assert!(!acps.is_empty(), "`{acp}` has no members");
    properties(ours_def).difference(&acps).cloned().collect()
}

#[test]
fn the_session_row_holds_only_acps_members_at_its_root() {
    assert_eq!(
        uniji_roots("SessionInfo", "SessionInfo"),
        Vec::<String>::new()
    );
}

/// Every ACP session method and the ACP type its params mirror.
const ACP_SESSION_PARAMS: &[(&str, &str)] = &[
    ("session/new", "NewSessionRequest"),
    ("session/fork", "ForkSessionRequest"),
    ("session/list", "ListSessionsRequest"),
    ("session/rewind", "RewindSessionRequest"),
    ("session/resume", "ResumeSessionRequest"),
    ("session/prompt", "PromptRequest"),
    ("session/request_permission", "RequestPermissionRequest"),
    ("session/cancel", "CancelSessionNotification"),
    ("session/close", "CloseSessionRequest"),
    ("session/delete", "DeleteSessionRequest"),
    ("session/archive", "ArchiveSessionRequest"),
    ("session/unarchive", "UnarchiveSessionRequest"),
    ("session/set_title", "SetSessionTitleRequest"),
    ("session/options", "SessionOptionsRequest"),
    ("session/set_config_option", "SetSessionConfigOptionRequest"),
    ("session/update", "UpdateSessionNotification"),
];

fn params_of(meta: &Value, method: &str) -> Option<String> {
    let entry = meta["methods"]
        .get(method)
        .or_else(|| meta["notifications"].get(method))?;
    entry["params"].as_str().map(str::to_owned)
}

#[test]
fn every_acp_session_method_is_paired_with_acps_params() {
    let (_, meta) = generate();
    let paired: BTreeSet<&str> = ACP_SESSION_PARAMS
        .iter()
        .map(|(method, _)| *method)
        .collect();
    for method in meta["acp_methods"].as_array().expect("an acp_methods list") {
        let method = method.as_str().expect("a method name");
        if method.starts_with("session/") && params_of(&meta, method).is_some() {
            assert!(paired.contains(method), "`{method}` has no ACP params type");
        }
    }
}

#[test]
fn no_acp_session_params_hold_a_uniji_member_at_their_root() {
    let (_, meta) = generate();
    for (method, acp) in ACP_SESSION_PARAMS {
        let reference =
            params_of(&meta, method).unwrap_or_else(|| panic!("`{method}` is not served"));
        if let Some(ours) = reference.strip_prefix(LOCAL) {
            assert_eq!(uniji_roots(ours, acp), Vec::<String>::new(), "{method}");
        }
    }
}

fn rust_sources(dir: &std::path::Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("a readable source dir") {
        let path = entry.expect("a dir entry").path();
        if path.is_dir() {
            rust_sources(&path, found);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            found.push(path);
        }
    }
}

#[test]
fn no_payload_type_renames_its_schema_name() {
    let mut sources = Vec::new();
    rust_sources(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut sources,
    );
    let mut renames = Vec::new();
    for path in sources {
        let text = std::fs::read_to_string(&path).expect("a readable source");
        for (line, content) in text.lines().enumerate() {
            if content.trim_start().starts_with("#[schemars(rename =") {
                renames.push(format!("{}:{}", path.display(), line + 1));
            }
        }
    }
    assert!(
        renames.is_empty(),
        "a payload type's Rust name is its schema name: {renames:#?}"
    );
}
