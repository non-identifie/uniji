use std::collections::BTreeSet;

use serde::Serialize;
use serde_json::{Value, json};
use uniji_protocol::elicitation::{EnumOptionMeta, PropertyMeta};
use uniji_protocol::entry::{
    BodyPatch, Delivery, DiffChangeMeta, EntryBody, MediaMeta, MessageMeta, v2,
};
use uniji_protocol::external_link::ExternalLink;
use uniji_protocol::file_link::{FileLink, LocationMeta, ResourceMeta};
use uniji_protocol::meta::key;
use uniji_protocol::prompt::STOP_CANCELLED;
use uniji_protocol::session_mention::SessionMention;
use uniji_protocol::session_options::{ChoiceMeta, OptionMeta, SessionConfigOption};
use uniji_protocol::tool_call::{ToolCallExplanation, ToolCallMeta, ToolCallRole, ToolCallSource};
use uniji_server::features::REVIEW_KEY;

use super::names::{META, Name, PATCHED};
use super::shapes::Shaped;
use super::{Acp, FORMAT_VERSION, StoredBody, StoredChunk, StoredPatch};
use crate::session_file::bytes::bodies;

fn body(value: Value) -> EntryBody {
    serde_json::from_value(value).expect("a body decodes")
}

fn stored(value: Value) -> StoredBody {
    serde_json::from_value(value).expect("a stored body decodes")
}

fn wire_members(names: &[Name]) -> Vec<&str> {
    let mut members: Vec<_> = names.iter().map(|name| name.wire).collect();
    members.sort_unstable();
    members
}

fn assert_names_every_member(names: &[Name], value: &Value) {
    let value = match value {
        Value::Array(items) => &items[0],
        value => value,
    };
    let held = value.as_object().expect("an object");
    let mut members: Vec<_> = held.keys().map(String::as_str).collect();
    members.sort_unstable();
    assert_eq!(members, wire_members(names));
    for name in names.iter().filter(|name| !name.within.is_empty()) {
        assert_names_every_member(name.within, &held[name.wire]);
    }
}

fn assert_key_names(key: &str, full: &impl Serialize) {
    let name = META
        .iter()
        .find(|name| name.wire == key)
        .unwrap_or_else(|| panic!("no stored spelling of {key}"));
    assert_names_every_member(
        name.within,
        &serde_json::to_value(full).expect("serializes"),
    );
}

#[test]
fn every_meta_member_the_wire_defines_has_a_stored_spelling() {
    let links = || {
        Some(vec![FileLink {
            start: 0,
            end: 1,
            uri: "u".into(),
            mime_type: Some("image/png".into()),
            line: Some(1),
            heading: Some("h".into()),
        }])
    };
    assert_key_names(
        key::MESSAGE,
        &MessageMeta {
            delivery: Some(Delivery {
                name: "n".into(),
                hook: true,
            }),
            links: links(),
            session_links: Some(vec![SessionMention {
                start: 0,
                end: 1,
                session_id: "s".into(),
            }]),
            external_links: Some(vec![ExternalLink {
                start: 0,
                end: 1,
                url: "u".into(),
                label: "l".into(),
                glyph: "g".into(),
                rule: "r".into(),
            }]),
            progress_update: Some(true),
        },
    );
    assert_key_names(
        key::TOOL_CALL,
        &ToolCallMeta {
            source: Some(ToolCallSource::Builtin {}),
            role: Some(ToolCallRole::TaskReport { origin: None }),
            steps: Some(Vec::new()),
            query: Some("q".into()),
            url: Some("u".into()),
            last_line: Some(1),
            description: Some("d".into()),
            explanation: Some(ToolCallExplanation::Failed {}),
        },
    );
    assert_key_names(key::RESOURCE, &ResourceMeta { links: links() });
    assert_key_names(
        key::LOCATION,
        &LocationMeta {
            uri: Some("u".into()),
        },
    );
    assert_key_names(
        key::DIFF_CHANGE,
        &DiffChangeMeta {
            unplaced: Some(true),
        },
    );
    assert_key_names(
        key::PROPERTY,
        &PropertyMeta {
            free_text_for: Some("p".into()),
        },
    );
    assert_key_names(
        key::ENUM_OPTION,
        &EnumOptionMeta {
            preview: Some("p".into()),
        },
    );
    assert_key_names(
        key::CHOICE,
        &ChoiceMeta {
            default: Some(true),
            recommended: Some(true),
            ladder: Some("l".into()),
            effort: None,
        },
    );
    assert_key_names(
        key::OPTION,
        &OptionMeta {
            read_only: Some(true),
        },
    );
    assert_key_names(
        key::MEDIA,
        &MediaMeta {
            width: Some(1),
            height: Some(1),
            path: Some("/a".into()),
        },
    );
}

const NEVER_STORED: &[&str] = &[
    key::PROMPT,
    key::INITIALIZE,
    key::SEQ,
    key::ENTRY,
    key::USAGE,
    key::AGENTS,
    key::AGENT_LIST,
    key::BACKENDS,
    key::HOME,
    key::DEFAULT_CWD,
    key::SUBSCRIPTIONS,
    key::UPLOAD,
    key::FETCH,
    key::UPSTREAM,
    key::ACCOUNTS,
    key::AUTH,
    key::DIRECTORIES,
    key::PUSH,
    uniji_protocol::daemon::key::SHUTDOWN,
    uniji_protocol::daemon::key::SESSION_TOOLS,
    key::WORKTREE,
    key::START_KEY,
    key::PAGE,
    key::ATTENTION,
    key::PENDING_ARCHIVE,
    key::DIFF,
    key::REFERENCES,
    key::MARK,
    key::SESSION_OPTIONS,
    key::SESSION,
    key::SESSION_NEW,
    key::SESSION_FORK,
    key::SESSION_REWIND,
    key::SESSION_LIST,
    key::SESSION_SET_TITLE,
    key::SESSION_SET_CONFIG_OPTION,
    key::SESSION_ARCHIVE,
    key::PARENT,
    key::ARCHIVE_FORCE,
    key::GENERATE_TITLE,
    key::FORM,
    key::PERMISSION,
    key::ELICITATION,
];

#[test]
fn a_forms_order_is_its_members_order_on_disk() {
    let asked = json!({"sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "e-1",
        "mode": "form", "message": "Which?", "requestedAt": 1,
        "requestedSchema": {"type": "object",
            "properties": {"b": {"type": "boolean"}, "a": {"type": "boolean"}},
            "_meta": {"sh.uniji/form": {"order": ["b", "a"]}}}});
    let held = body(asked);
    let written = serde_json::to_string(&StoredBody::of(&held).expect("stores")).expect("writes");
    assert!(
        written.contains(r#""properties":{"b":{"type":"boolean"},"a":{"type":"boolean"}}}"#),
        "{written}"
    );
    let read: StoredBody = serde_json::from_str(&written).expect("decodes");
    assert_eq!(read.read(FORMAT_VERSION), held);
}

#[test]
fn every_meta_key_the_wire_defines_is_spelled_or_never_stored() {
    for key in key::ALL {
        let spelled = META.iter().any(|name| name.wire == *key);
        assert_ne!(
            spelled,
            NEVER_STORED.contains(key),
            "{key} reaches the session file or it does not: give it a stored spelling in \
             `stored/names.rs`, or list it as never stored"
        );
    }
    assert_eq!(
        META.iter()
            .filter(|name| name.within.is_empty())
            .map(|name| name.wire)
            .collect::<Vec<_>>(),
        [REVIEW_KEY],
        "a key with no spelled members is stored as the wire has it"
    );
}

#[test]
fn a_patch_spells_each_kind_as_its_whole_body_is_stored() {
    let complete = [
        (
            "_sh.uniji/permission",
            json!({"outcome": {"outcome": "selected", "optionId": "allow"}, "decidedAt": 8}),
        ),
        (
            "_sh.uniji/elicitation",
            json!({"response": {"action": "cancel"}, "decidedAt": 8}),
        ),
    ];
    assert_eq!(
        PATCHED.iter().map(|kind| kind.stored).collect::<Vec<_>>(),
        complete.clone().map(|(tag, _)| tag)
    );
    for (kind, (_, decided)) in PATCHED.iter().zip(complete) {
        let mut whole = bodies()
            .into_iter()
            .find(|body| body["sessionUpdate"] == kind.wire)
            .expect("the kind is pinned");
        for (name, value) in decided.as_object().expect("an object") {
            whole[name] = value.clone();
        }
        let whole = body(whole);
        let patch = BodyPatch::whole(&whole);
        assert_eq!(patch.session_update(), Some(kind.wire));
        assert_names_every_member(kind.within, &Value::Object(patch.0.clone()));

        let stored = StoredPatch::of(&patch);
        assert_eq!(
            serde_json::to_value(&stored).expect("serializes"),
            serde_json::to_value(StoredBody::of(&whole).expect("stores")).expect("serializes")
        );
        assert_eq!(stored.read(FORMAT_VERSION), patch);
    }
}

#[test]
fn every_body_reads_back_as_it_was_stored() {
    for value in bodies() {
        let held = body(value);
        let written =
            serde_json::to_string(&StoredBody::of(&held).expect("stores")).expect("serializes");
        let read: StoredBody = serde_json::from_str(&written).expect("decodes");
        assert_eq!(read.read(FORMAT_VERSION), held, "{written}");
    }
}

#[test]
fn a_turn_ends_stop_reason_is_stored_as_the_wire_spells_it() {
    let ended = body(json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": STOP_CANCELLED}));
    let on_disk = json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "cancelled"});
    let written = StoredBody::of(&ended).expect("serializes");
    assert_eq!(serde_json::to_value(written).expect("serializes"), on_disk);
    for version in 0..=FORMAT_VERSION {
        assert_eq!(stored(on_disk.clone()).read(version), ended);
    }
    let retired = json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "_interrupted"});
    assert_eq!(
        stored(retired).read(FORMAT_VERSION),
        body(json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "_interrupted"})),
        "a retired spelling is read as written, with no alias"
    );
}

#[test]
fn a_tool_calls_keys_and_role_are_stored_as_the_wire_spells_them() {
    let call = body(
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "c",
        "content": [{"type": "diff", "changes": [{"operation": "modify", "path": "/a.rs",
            "_meta": {"sh.uniji/diffChange": {"unplaced": true}}}]}],
        "_meta": {"sh.uniji/toolCall": {"role": {"type": "task_report", "origin": "b"}}}}),
    );
    let on_disk = json!({"sessionUpdate": "tool_call_update", "toolCallId": "c",
        "content": [{"type": "diff", "changes": [{"operation": "modify", "path": "/a.rs",
            "_meta": {"sh.uniji/diffChange": {"unplaced": true}}}]}],
        "_meta": {"sh.uniji/toolCall": {"role": {"type": "task_report", "origin": "b"}}}});
    let written = StoredBody::of(&call).expect("serializes");
    assert_eq!(serde_json::to_value(written).expect("serializes"), on_disk);
    for version in 0..=FORMAT_VERSION {
        assert_eq!(stored(on_disk.clone()).read(version), call);
    }
}

#[test]
fn a_known_tag_that_does_not_decode_is_kept_whole() {
    for undecodable in [
        json!({"sessionUpdate": "_sh.uniji/error", "message": 3}),
        json!({"sessionUpdate": "agent_message", "messageId": 3}),
        json!({"sessionUpdate": "_sh.uniji/permission", "permissionId": "p", "title": "t",
            "options": 3, "later": 1}),
        json!({"sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "e", "message": "m",
            "response": {"action": 3}, "later": 1}),
    ] {
        let EntryBody::Unknown(held) = stored(undecodable.clone()).read(FORMAT_VERSION) else {
            panic!("{undecodable} decodes");
        };
        assert_eq!(held.update, undecodable);
    }
}

#[test]
fn a_kept_update_is_served_raw_after_a_restore_and_a_stored_body_wrapped() {
    let raw = json!({"sessionUpdate": "hologram", "shimmer": 4});
    let written = StoredBody::of(&body(raw.clone())).expect("serializes");
    let on_disk = serde_json::to_value(written).expect("serializes");
    assert_eq!(
        on_disk,
        json!({"sessionUpdate": "_sh.uniji/unknown", "update": raw})
    );
    let restored = stored(on_disk).read(FORMAT_VERSION);
    assert_eq!(serde_json::to_value(&restored).expect("serializes"), raw);

    let newer = json!({"sessionUpdate": "_sh.uniji/hologram", "shimmer": 4});
    let unread = stored(newer.clone()).read(FORMAT_VERSION);
    let wrapped = json!({"sessionUpdate": "_sh.uniji/unknown", "update": newer});
    assert_eq!(serde_json::to_value(&unread).expect("serializes"), wrapped);
    let rewritten =
        serde_json::to_value(StoredBody::of(&unread).expect("serializes")).expect("serializes");
    let reread = stored(rewritten).read(FORMAT_VERSION);
    assert_eq!(
        serde_json::to_value(&reread).expect("serializes"),
        wrapped,
        "a stored body written again stays a stored body"
    );
}

#[test]
fn an_undecodable_body_of_a_renamed_kind_is_kept_as_it_was_written() {
    for undecodable in [
        json!({"sessionUpdate": "_permission", "permissionId": "p", "title": "t", "options": 3}),
        json!({"sessionUpdate": "_error", "message": 3}),
    ] {
        let EntryBody::Unknown(held) = stored(undecodable.clone()).read(0) else {
            panic!("{undecodable} decodes");
        };
        assert_eq!(held.update, undecodable);
    }
}

#[test]
fn a_source_a_role_and_a_step_of_no_known_type_keep_their_members_on_disk() {
    let told = json!({
        "source": {"type": "hologram", "shimmer": 4, "nested": {"a": [1, null]}},
        "role": {"type": "duet", "with": "call_2"},
        "steps": [{"name": "Beam", "kind": "_vendor_beam", "lux": 9}]
    });
    let held = body(
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "c",
        "_meta": {"sh.uniji/toolCall": told}}),
    );
    let written = serde_json::to_value(StoredBody::of(&held).expect("stores")).expect("writes");
    let read = stored(written).read(FORMAT_VERSION);
    let read = serde_json::to_value(read).expect("serializes");
    assert_eq!(read["_meta"], json!({"sh.uniji/toolCall": told}));
    let typed: ToolCallMeta =
        serde_json::from_value(read["_meta"]["sh.uniji/toolCall"].clone()).expect("decodes");
    assert_eq!(serde_json::to_value(typed).expect("serializes"), told);
}

#[test]
fn a_null_member_of_a_patch_still_clears() {
    let patch: BodyPatch = serde_json::from_value(json!({"sessionUpdate": "_sh.uniji/permission",
        "permissionId": "perm-1", "description": null}))
    .expect("decodes");
    let read = StoredPatch::of(&patch).read(FORMAT_VERSION);
    let mut permission = body(bodies()[7].clone());
    permission.patch(&read).expect("applies");
    let EntryBody::Permission(permission) = permission else {
        panic!("a permission");
    };
    assert_eq!(permission.description, None);
}

#[test]
fn a_stored_meta_patch_replaces_it_whole_in_a_file_of_any_version() {
    let stored: StoredPatch = serde_json::from_value(
        json!({"sessionUpdate": "agent_message", "messageId": "m", "_meta": {"vendor": 3}}),
    )
    .expect("decodes");
    for version in 0..=FORMAT_VERSION {
        let mut body = body(json!({"sessionUpdate": "agent_message", "messageId": "m",
            "_meta": {"vendor": 1, "dropped": 2}}));
        stored.clone().apply(&mut body, version).expect("applies");
        assert_eq!(
            serde_json::to_value(&body).expect("serializes")["_meta"],
            json!({"vendor": 3}),
            "version {version}"
        );
    }
}

#[test]
fn what_a_tool_took_or_returned_is_left_as_the_agent_wrote_it() {
    let own = json!({"_meta": {"sh.uniji/toolCall": {"query": "q"}}});
    let call = json!({"toolCallId": "c", "rawInput": own, "rawOutput": [own]});
    let held: Acp<v2::ToolCallUpdate> = serde_json::from_value(call.clone()).expect("decodes");
    let read = held.read().expect("reads");
    assert_eq!(
        serde_json::to_value(read).expect("serializes")["rawOutput"],
        call["rawOutput"]
    );
}

#[test]
fn what_an_unknown_acp_variant_holds_is_left_as_it_was_written() {
    let own = json!({"_meta": {"sh.uniji/toolCall": {"query": "q"}}});
    let option = json!({"configId": "c", "name": "C", "type": "custom", "value": own,
        "options": [own], "content": own});
    let held: Acp<SessionConfigOption> = serde_json::from_value(option.clone()).expect("decodes");
    assert_eq!(
        serde_json::to_value(held.read().expect("reads")).expect("serializes"),
        option
    );

    let call = json!({"toolCallId": "c", "content": [
        {"type": "hologram", "content": own},
        {"type": "diff", "changes": [{"operation": "fold", "payload": own}]}]});
    let held: Acp<v2::ToolCallUpdate> = serde_json::from_value(call.clone()).expect("decodes");
    assert_eq!(
        serde_json::to_value(held.read().expect("reads")).expect("serializes"),
        call
    );

    let chunk = json!({"type": "hologram", "content": own});
    assert_eq!(StoredChunk::of(&chunk).read(), chunk);
}

#[test]
fn an_unknown_acp_variant_keeps_its_own_meta_as_it_was_written() {
    let own = json!({"sh.uniji/toolCall": {"query": "q"}});
    let hologram = json!({"type": "hologram", "_meta": own});
    assert_eq!(StoredChunk::of(&hologram).read(), hologram);

    let call = json!({"toolCallId": "c", "content": [hologram]});
    let held: Acp<v2::ToolCallUpdate> = serde_json::from_value(call.clone()).expect("decodes");
    assert_eq!(
        serde_json::to_value(held.read().expect("reads")).expect("serializes"),
        call
    );

    let message = json!({"messageId": "m", "content": [hologram]});
    let held: Acp<v2::AgentMessage> = serde_json::from_value(message.clone()).expect("decodes");
    assert_eq!(
        serde_json::to_value(held.read().expect("reads")).expect("serializes"),
        message
    );
}

fn read_back<T>(value: &Value) -> Value
where
    T: Shaped + serde::Serialize + serde::de::DeserializeOwned,
{
    let held: Acp<T> = serde_json::from_value(value.clone()).expect("decodes");
    serde_json::to_value(held.read().expect("reads")).expect("serializes")
}

#[test]
fn an_unknown_kind_of_items_or_outcome_keeps_its_meta_as_it_was_written() {
    let own = json!({"sh.uniji/toolCall": {"query": "q"}});
    let schema = json!({"type": "object", "properties": {"p": {"type": "array",
        "items": {"type": "custom", "_meta": own, "anyOf": [{"_meta": own}]}}}});
    assert_eq!(read_back::<v2::ElicitationSchema>(&schema), schema);

    let outcome = json!({"outcome": "_deferred", "_meta": own});
    assert_eq!(read_back::<v2::RequestPermissionOutcome>(&outcome), outcome);
}

#[test]
fn items_and_outcomes_acp_knows_have_their_meta_read() {
    let own = json!({"sh.uniji/toolCall": {"query": "q"}});
    let lifted = json!({"sh.uniji/toolCall": {"query": "q"}});
    for items in [
        json!({"type": "string", "enum": ["a"], "_meta": own}),
        json!({"anyOf": [{"const": "a", "title": "A", "_meta": own}], "_meta": own}),
    ] {
        let schema = json!({"type": "object",
            "properties": {"p": {"type": "array", "items": items}}});
        let read = read_back::<v2::ElicitationSchema>(&schema);
        let read = &read["properties"]["p"]["items"];
        assert_eq!(read["_meta"], lifted);
        if items.get("anyOf").is_some() {
            assert_eq!(read["anyOf"][0]["_meta"], lifted);
        }
    }
    for outcome in [
        json!({"outcome": "selected", "optionId": "o", "_meta": own}),
        json!({"outcome": "cancelled", "_meta": own}),
    ] {
        let read = read_back::<v2::RequestPermissionOutcome>(&outcome);
        assert_eq!(read["_meta"], lifted, "{outcome}");
    }
}

fn meta_paths_in_acp(
    node: &Value,
    defs: &Value,
    path: &str,
    within: &[&str],
    found: &mut BTreeSet<String>,
) {
    if !node.is_object() {
        return;
    }
    if let Some(name) = node["$ref"].as_str().and_then(|to| to.rsplit('/').next())
        && !within.contains(&name)
    {
        let within = [within, &[name]].concat();
        meta_paths_in_acp(&defs[name], defs, path, &within, found);
    }
    for group in ["allOf", "anyOf", "oneOf"] {
        for part in node[group].as_array().into_iter().flatten() {
            meta_paths_in_acp(part, defs, path, within, found);
        }
    }
    for (name, member) in node["properties"].as_object().into_iter().flatten() {
        if name == "_meta" {
            found.insert(path.to_string());
        } else {
            meta_paths_in_acp(member, defs, &format!("{path}.{name}"), within, found);
        }
    }
    meta_paths_in_acp(&node["items"], defs, path, within, found);
    let any = format!("{path}.*");
    meta_paths_in_acp(&node["additionalProperties"], defs, &any, within, found);
}

#[test]
fn every_place_acp_holds_meta_is_in_the_table() {
    let schema: Value =
        serde_json::from_str(include_str!("../../../uniji-protocol/schema/acp.json"))
            .expect("the schema parses");
    for (name, shape) in [
        ("UserMessage", v2::UserMessage::SHAPE),
        ("AgentMessage", v2::AgentMessage::SHAPE),
        ("AgentThought", v2::AgentThought::SHAPE),
        ("ToolCallUpdate", v2::ToolCallUpdate::SHAPE),
        ("PlanUpdate", v2::PlanUpdate::SHAPE),
        ("TerminalUpdate", v2::TerminalUpdate::SHAPE),
        ("CompactionUpdate", v2::CompactionUpdate::SHAPE),
        (
            "RequestPermissionSubject",
            v2::RequestPermissionSubject::SHAPE,
        ),
        ("PermissionOption", Vec::<v2::PermissionOption>::SHAPE),
        (
            "RequestPermissionOutcome",
            v2::RequestPermissionOutcome::SHAPE,
        ),
        ("ElicitationSchema", v2::ElicitationSchema::SHAPE),
        (
            "CreateElicitationResponse",
            v2::CreateElicitationResponse::SHAPE,
        ),
        ("SessionConfigOption", SessionConfigOption::SHAPE),
    ] {
        let mut defined = BTreeSet::new();
        meta_paths_in_acp(
            &schema["$defs"][name],
            &schema["$defs"],
            name,
            &[name],
            &mut defined,
        );
        assert!(
            !defined.is_empty(),
            "the schema defines no _meta for {name}"
        );
        let mut listed = BTreeSet::new();
        shape.meta_paths(name, &mut listed);
        let missed: Vec<_> = defined.difference(&listed).collect();
        assert!(missed.is_empty(), "{missed:?}");
    }
}

#[test]
fn every_known_leaf_variant_has_its_own_meta_read() {
    for kind in ["string", "number", "integer", "boolean", "array"] {
        let mut property = json!({"type": kind, "_meta": {"sh.uniji/toolCall": {"query": "q"}}});
        if kind == "array" {
            property["items"] = json!({"type": "string", "enum": ["a"]});
        }
        let schema = json!({"type": "object", "properties": {"p": property}});
        let held: Acp<v2::ElicitationSchema> = serde_json::from_value(schema).expect("decodes");
        let read = serde_json::to_value(held.read().expect("reads")).expect("serializes");
        assert_eq!(
            read["properties"]["p"]["_meta"],
            json!({"sh.uniji/toolCall": {"query": "q"}}),
            "{kind}"
        );
    }

    for option in [
        json!({"type": "boolean", "currentValue": true}),
        json!({"type": "custom", "value": 1}),
    ] {
        let mut option = option;
        option["configId"] = json!("c");
        option["name"] = json!("C");
        option["_meta"] = json!({"sh.uniji/toolCall": {"query": "q"}});
        let held: Acp<SessionConfigOption> =
            serde_json::from_value(option.clone()).expect("decodes");
        let read = serde_json::to_value(held.read().expect("reads")).expect("serializes");
        assert_eq!(
            read["_meta"],
            json!({"sh.uniji/toolCall": {"query": "q"}}),
            "{option}"
        );
    }

    let plan = json!({"plan": {"type": "markdown", "planId": "p", "content": "# a",
        "_meta": {"sh.uniji/toolCall": {"source": "s"}}}});
    let held: Acp<v2::PlanUpdate> = serde_json::from_value(plan).expect("decodes");
    let read = serde_json::to_value(held.read().expect("reads")).expect("serializes");
    assert_eq!(
        read["plan"]["_meta"],
        json!({"sh.uniji/toolCall": {"source": "s"}})
    );
}

#[test]
fn a_form_property_named_meta_is_a_property() {
    let schema = json!({"type": "object", "properties": {
        "_meta": {"type": "string", "title": "Meta",
            "_meta": {"sh.uniji/toolCall": {"query": "q"}}}}});
    let held: Acp<v2::ElicitationSchema> = serde_json::from_value(schema).expect("decodes");
    let read = serde_json::to_value(held.read().expect("reads")).expect("serializes");
    assert_eq!(
        read["properties"]["_meta"],
        json!({"type": "string", "title": "Meta",
            "_meta": {"sh.uniji/toolCall": {"query": "q"}}})
    );
}

#[test]
fn a_session_message_is_stored_as_a_user_message_naming_its_sender() {
    let held = body(
        json!({"sessionUpdate": "session_message", "messageId": "m-7",
        "senderSessionId": "stub:1:a", "content": [{"type": "text", "text": "Go."}],
        "_meta": {"sh.uniji/review": {"id": "rv_1", "title": "Icons"}}}),
    );
    let written = serde_json::to_value(StoredBody::of(&held).expect("stores")).expect("writes");
    assert_eq!(
        written,
        json!({"sessionUpdate": "user_message", "messageId": "m-7",
            "content": [{"type": "text", "text": "Go."}],
            "_meta": {"sh.uniji/review": {"id": "rv_1", "title": "Icons"},
                "sh.uniji/message": {"sender": {"sessionId": "stub:1:a"}}}})
    );
    assert_eq!(stored(written).read(FORMAT_VERSION), held);
}

#[test]
fn a_user_message_stored_with_a_sender_reads_as_its_session_message() {
    let on_disk = json!({"sessionUpdate": "user_message", "messageId": "m-7",
        "content": [{"type": "text", "text": "Go."}],
        "_meta": {"sh.uniji/message": {
            "sender": {"sessionId": "stub:1:a", "title": "Fix login"},
            "delivery": {"name": "Morning digest"}}}});
    assert_eq!(
        serde_json::to_value(stored(on_disk).read(FORMAT_VERSION)).expect("serializes"),
        json!({"sessionUpdate": "session_message", "messageId": "m-7",
            "senderSessionId": "stub:1:a", "content": [{"type": "text", "text": "Go."}],
            "_meta": {"sh.uniji/message": {"delivery": {"name": "Morning digest"}}}})
    );
    let alone = json!({"sessionUpdate": "user_message", "messageId": "m-8",
        "_meta": {"sh.uniji/message": {"sender": {"sessionId": "stub:1:a"}}}});
    assert_eq!(
        serde_json::to_value(stored(alone).read(FORMAT_VERSION)).expect("serializes"),
        json!({"sessionUpdate": "session_message", "messageId": "m-8",
            "senderSessionId": "stub:1:a"})
    );
}

#[test]
fn a_session_message_naming_no_sender_stays_one() {
    let held = body(
        json!({"sessionUpdate": "session_message", "messageId": "m-7",
        "content": [{"type": "text", "text": "Go."}]}),
    );
    let written = serde_json::to_value(StoredBody::of(&held).expect("stores")).expect("writes");
    assert_eq!(
        written["_meta"],
        json!({"sh.uniji/message": {"sender": {}}}),
        "{written}"
    );
    assert_eq!(stored(written).read(FORMAT_VERSION), held);
}

#[test]
fn a_sender_mark_naming_no_session_leaves_the_user_message() {
    for sender in [
        json!("a1"),
        json!({"title": "Fix login"}),
        json!({"sessionId": 3}),
    ] {
        let on_disk = json!({"sessionUpdate": "user_message", "messageId": "m-7",
            "_meta": {"sh.uniji/message": {"sender": sender}}});
        let read = stored(on_disk.clone()).read(FORMAT_VERSION);
        let EntryBody::UserMessage(_) = &read else {
            panic!("{sender} is no session message, not {read:?}");
        };
        let rewritten =
            serde_json::to_value(StoredBody::of(&read).expect("stores")).expect("writes");
        assert_eq!(rewritten, on_disk, "the mark is kept as it was written");
    }
}
