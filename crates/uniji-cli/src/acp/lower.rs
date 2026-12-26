//! A session's Uniji stream lowered to ACP v1 `session/update`s, for an editor that speaks
//! v1: the reverse of the server's lift of a v1 agent's updates.
//!
//! Dropped, never sent as v2: what v1 has no slot for (a message's patch, Uniji's own kinds),
//! and what it carries only to a client advertising it when this one did not (a plan by id,
//! a compaction, a notice, a session reference, a message from another session). A terminal
//! has no update of its own: it reaches the editor through the call that names it.

use std::collections::HashMap;

use agent_client_protocol::v1::schema::{SessionUpdate, ToolCallContent};
use serde_json::{Map, Value, json};
use uniji_protocol::update::{EntryMeta, EntryOp};

use super::questions::Shows;
use super::terminals::{self, Terminals};

const TAG: &str = "sessionUpdate";

/// The state lowering needs across updates: v2 grows a tool call's content by chunks, and
/// v1 replaces it whole, so each call's content is held to resend; v2 sends only the usage
/// members that moved, and v1 whole readings, so the last reading is held to merge into; a
/// terminal is held to be updates through the call that names it.
#[derive(Debug, Default)]
pub(crate) struct Lowering {
    calls: HashMap<u64, Call>,
    usage: Map<String, Value>,
    terminals: Terminals,
    delegations: Vec<Delegation>,
}

/// A sub-agent's session a `think` call names, on the transcript of the session that started it.
#[derive(Debug)]
pub(super) struct Delegation {
    pub(super) child: String,
    pub(super) title: Option<String>,
}

#[derive(Debug)]
struct Call {
    fields: Map<String, Value>,
    content: Vec<Value>,
}

impl Call {
    fn tool_call_id(&self) -> Value {
        self.fields.get("toolCallId").cloned().unwrap_or_default()
    }

    fn absorb(&mut self, update: &Map<String, Value>) {
        for (name, value) in update {
            if value.is_null() {
                self.fields.remove(name);
            } else {
                self.fields.insert(name.clone(), value.clone());
            }
        }
    }
}

const MESSAGE_FIELDS: [&str; 6] = [
    "messageId",
    "senderSessionId",
    "recipientSessionId",
    "senderMessageId",
    "recipientMessageId",
    "content",
];

const CALL_FIELDS: [&str; 7] = [
    "toolCallId",
    "title",
    "kind",
    "status",
    "locations",
    "rawInput",
    "rawOutput",
];

impl Lowering {
    /// The v1 updates `update` reads as, none when v1 has no slot for it.
    pub(crate) fn lower(
        &mut self,
        update: &Value,
        entry: Option<&EntryMeta>,
        shows: Shows,
    ) -> Vec<SessionUpdate> {
        let lowered = match entry {
            None => self.session_state(update, shows).into_iter().collect(),
            Some(entry) => match entry.op {
                EntryOp::Add => self.added(entry.id, update, shows),
                EntryOp::Append => self.appended(entry.id, update, shows),
                EntryOp::Patch => self.patched(entry.id, update, shows),
                _ => Vec::new(),
            },
        };
        lowered
            .into_iter()
            .filter_map(|value| {
                let kind = tag(&value).unwrap_or_default().to_owned();
                serde_json::from_value(value)
                    .map_err(|error| dropped(&kind, &error))
                    .ok()
            })
            .collect()
    }

    /// The sub-agents the calls lowered since the last reading name, which the editor has to be
    /// told of before those calls reach it.
    pub(super) fn delegations(&mut self) -> Vec<Delegation> {
        std::mem::take(&mut self.delegations)
    }

    pub(super) fn holds_call(&self, tool_call_id: &str) -> bool {
        self.calls
            .values()
            .any(|call| call.tool_call_id() == tool_call_id)
    }

    fn delegate(&mut self, id: u64, shows: Shows) {
        let Some(call) = self.calls.get(&id).filter(|_| shows.subagents) else {
            return;
        };
        if call.fields.get("kind").is_none_or(|kind| kind != "think") {
            return;
        }
        let title = call.fields.get("title").and_then(Value::as_str);
        let named = call
            .content
            .iter()
            .filter(|item| item["type"] == "session")
            .filter_map(|item| item["sessionId"].as_str())
            .map(|child| Delegation {
                child: child.to_owned(),
                title: title.filter(|title| !title.is_empty()).map(str::to_owned),
            });
        self.delegations.extend(named);
    }

    fn added(&mut self, id: u64, body: &Value, shows: Shows) -> Vec<Value> {
        match tag(body) {
            Some(kind @ ("user_message" | "agent_message" | "agent_thought")) => body["content"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|block| chunk(kind, body, block))
                .collect(),
            Some("tool_call_update") => {
                let mut fields = members(body, &CALL_FIELDS);
                fields.entry("title").or_insert_with(|| "".into());
                let content = body["content"].as_array().cloned().unwrap_or_default();
                self.calls.insert(id, Call { fields, content });
                self.delegate(id, shows);
                let mut updates = self.announcements(id, shows);
                if updates.is_empty() {
                    updates.extend(self.tool_call(id, shows));
                }
                updates
            }
            Some("terminal_update") => self.terminal_added(id, body, shows),
            Some("plan_update") => plan(body, shows).into_iter().collect(),
            Some("compaction_update") if shows.compactions => vec![without_meta(body)],
            Some("session_message") if shows.subagents => vec![session_message(body)],
            _ => Vec::new(),
        }
    }

    fn appended(&mut self, id: u64, chunk: &Value, shows: Shows) -> Vec<Value> {
        match tag(chunk) {
            Some("user_message_chunk" | "agent_message_chunk" | "agent_thought_chunk") => {
                vec![chunk.clone()]
            }
            Some("compaction_summary_chunk") if shows.compactions => vec![without_meta(chunk)],
            Some("session_message_chunk") if shows.subagents => vec![without_meta(chunk)],
            Some("tool_call_content_chunk") => self.call_grown(id, chunk, shows),
            Some("terminal_output_chunk") => match self.terminals.grow(id, chunk) {
                Some(terminal) => self.terminal_moved(&terminal, false, shows),
                None => Vec::new(),
            },
            _ => Vec::new(),
        }
    }

    fn call_grown(&mut self, id: u64, chunk: &Value, shows: Shows) -> Vec<Value> {
        let (Some(item), Some(call)) = (chunk.get("content"), self.calls.get_mut(&id)) else {
            return Vec::new();
        };
        call.content.push(item.clone());
        let update = json!({
            TAG: "tool_call_update",
            "toolCallId": call.tool_call_id(),
            "content": lowered_content("tool_call_update", &call.content, &self.terminals, shows),
        });
        self.delegate(id, shows);
        let mut updates = self.announcements(id, shows);
        if updates.is_empty() {
            updates.push(update);
        }
        updates
    }

    fn patched(&mut self, id: u64, patch: &Value, shows: Shows) -> Vec<Value> {
        match tag(patch) {
            Some("tool_call_update") => {
                let mut update = members(patch, &CALL_FIELDS);
                if let Some(call) = self.calls.get_mut(&id) {
                    call.absorb(&update);
                }
                update.retain(|_, value| !value.is_null());
                if let (Some(content), Some(call)) = (patch.get("content"), self.calls.get_mut(&id))
                {
                    call.content = content.as_array().cloned().unwrap_or_default();
                    update.insert(
                        "content".into(),
                        lowered_content("tool_call_update", &call.content, &self.terminals, shows)
                            .into(),
                    );
                    self.delegate(id, shows);
                    let updates = self.announcements(id, shows);
                    if !updates.is_empty() {
                        return updates;
                    }
                }
                if update.len() < 2 {
                    return Vec::new();
                }
                update.insert(TAG.into(), "tool_call_update".into());
                vec![Value::Object(update)]
            }
            Some("plan_update") => plan(patch, shows).into_iter().collect(),
            Some("compaction_update") if shows.compactions => vec![without_meta(patch)],
            Some("session_message") if shows.subagents => vec![session_message(patch)],
            Some("terminal_update") => match self.terminals.patch(id, patch) {
                Some((terminal, replaced)) => self.terminal_moved(&terminal, replaced, shows),
                None => Vec::new(),
            },
            _ => Vec::new(),
        }
    }

    fn tool_call(&self, id: u64, shows: Shows) -> Option<Value> {
        let call = self.calls.get(&id)?;
        let mut value = call.fields.clone();
        value.insert(TAG.into(), "tool_call".into());
        value.insert(
            "content".into(),
            lowered_content("tool_call", &call.content, &self.terminals, shows).into(),
        );
        Some(Value::Object(value))
    }

    /// For an editor drawing terminals: the call again as a `tool_call`, once for each terminal
    /// it names that the editor was not told of, then what that terminal holds. Zed registers a
    /// terminal from `terminal_info` on a `tool_call`, and reads output and exit on an update
    /// (`agent_servers/src/acp/v1.rs`).
    fn announcements(&mut self, id: u64, shows: Shows) -> Vec<Value> {
        let Some(call) = self.calls.get(&id) else {
            return Vec::new();
        };
        let named: Vec<String> = terminals::named(&call.content).map(str::to_owned).collect();
        for terminal in &named {
            self.terminals.link(terminal, id);
        }
        if !shows.terminals {
            return Vec::new();
        }
        let mut updates = Vec::new();
        for terminal in &named {
            let Some(info) = self.terminals.announce(terminal) else {
                continue;
            };
            let Some(mut call) = self.tool_call(id, shows) else {
                break;
            };
            call["_meta"] = info;
            updates.push(call);
            updates.extend(self.terminal_reading(id, terminal));
        }
        updates
    }

    fn terminal_reading(&mut self, id: u64, terminal: &str) -> Option<Value> {
        let meta = self.terminals.reading(terminal)?;
        let call = self.calls.get(&id)?;
        Some(json!({TAG: "tool_call_update", "toolCallId": call.tool_call_id(), "_meta": meta}))
    }

    fn terminal_added(&mut self, entry: u64, body: &Value, shows: Shows) -> Vec<Value> {
        let Some(terminal) = self.terminals.add(entry, body) else {
            return Vec::new();
        };
        let naming = self.calls.iter().find_map(|(id, call)| {
            terminals::named(&call.content)
                .any(|named| named == terminal)
                .then_some(*id)
        });
        let Some(call) = naming else {
            return Vec::new();
        };
        self.terminals.link(&terminal, call);
        self.terminal_moved(&terminal, true, shows)
    }

    /// What `terminal` gained, updates on the call that names it: its `_meta` keys for an editor
    /// that draws terminals, else the call's content, whole.
    fn terminal_moved(&mut self, terminal: &str, replaced: bool, shows: Shows) -> Vec<Value> {
        let Some(id) = self.terminals.call(terminal) else {
            return Vec::new();
        };
        if shows.terminals {
            let mut updates = self.announcements(id, shows);
            updates.extend(self.terminal_reading(id, terminal));
            return updates;
        }
        let Some(call) = self.calls.get(&id) else {
            return Vec::new();
        };
        if !self.terminals.console_due(terminal, replaced) {
            return Vec::new();
        }
        vec![json!({
            TAG: "tool_call_update",
            "toolCallId": call.tool_call_id(),
            "content": lowered_content("tool_call_update", &call.content, &self.terminals, shows),
        })]
    }
}

type Reads = fn(&Value) -> bool;

const USAGE_MEMBERS: [(&str, Reads); 3] = [
    ("used", Value::is_u64),
    ("size", Value::is_u64),
    ("cost", Value::is_object),
];

impl Lowering {
    /// A session-state update v1 has a slot for: usage, commands, configuration options, and a
    /// notice or a plan's removal for an editor declaring it shows them.
    fn session_state(&mut self, update: &Value, shows: Shows) -> Option<Value> {
        match tag(update)? {
            "notice" if shows.notices => Some(without_meta(update)),
            "plan_removed" if shows.plans => Some(without_meta(update)),
            "usage_update" => self.usage(update),
            "available_commands_update" => Some(json!({
                TAG: "available_commands_update",
                "availableCommands": update["availableCommands"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(command)
                    .collect::<Vec<_>>(),
            })),
            "config_option_update" => Some(json!({
                TAG: "config_option_update",
                "configOptions": config_options(update, shows),
            })),
            _ => None,
        }
    }

    /// v2 leaves a member out to keep its last value and sends `null` to clear it, where v1
    /// requires `used` and `size` in every reading: the reading once both are known.
    fn usage(&mut self, update: &Value) -> Option<Value> {
        for (member, reads) in USAGE_MEMBERS {
            if update
                .get(member)
                .is_some_and(|value| !value.is_null() && !reads(value))
            {
                dropped("usage_update", &format!("`{member}` is not what v1 reads"));
                return None;
            }
        }
        for (member, _) in USAGE_MEMBERS {
            match update.get(member) {
                None => {}
                Some(Value::Null) => {
                    self.usage.remove(member);
                }
                Some(value) => {
                    self.usage.insert(member.to_owned(), value.clone());
                }
            }
        }
        if !(self.usage.contains_key("used") && self.usage.contains_key("size")) {
            return None;
        }
        let mut reading = self.usage.clone();
        reading.insert(TAG.into(), "usage_update".into());
        Some(Value::Object(reading))
    }
}

/// `answer`'s configuration options as v1 has them: v2 names an option's id `configId` and a
/// group's `groupId`, v1 `id` and `group`. Uniji's marks stay behind, since v1 reads none of
/// them, and so does a boolean option for an editor that did not declare it shows one.
pub(super) fn config_options(answer: &Value, shows: Shows) -> Vec<Value> {
    answer["configOptions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|option| shows.booleans || option["type"] != "boolean")
        .filter_map(|option| {
            let mut lowered = option.as_object()?.clone();
            lowered.remove("_meta");
            let id = lowered.remove("configId")?;
            lowered.insert("id".into(), id);
            if let Some(groups) = lowered.get_mut("options").and_then(Value::as_array_mut) {
                for group in groups.iter_mut().filter_map(Value::as_object_mut) {
                    if let Some(id) = group.remove("groupId") {
                        group.insert("group".into(), id);
                    }
                }
            }
            Some(Value::Object(lowered))
        })
        .collect()
}

/// v2 tags a command and its input with a `type`; v1 tags neither, and has no skill.
fn command(command: &Value) -> Option<Value> {
    if command.get("type").is_some_and(|kind| kind != "command") {
        return None;
    }
    let mut lowered = members(command, &["name", "description"]);
    if let Some(hint) = command["input"]
        .get("hint")
        .filter(|_| command["input"]["type"] == "text")
    {
        lowered.insert("input".into(), json!({"hint": hint}));
    }
    Some(Value::Object(lowered))
}

fn chunk(kind: &str, body: &Value, block: &Value) -> Value {
    let mut chunk = members(body, &["messageId"]);
    chunk.insert(TAG.into(), format!("{kind}_chunk").into());
    chunk.insert("content".into(), block.clone());
    Value::Object(chunk)
}

/// v1's `plan_update`, for an editor declaring `plan`; otherwise v1's older `plan`, a list of
/// steps, where a markdown plan has no slot.
fn plan(body: &Value, shows: Shows) -> Option<Value> {
    let plan = &body["plan"];
    if shows.plans {
        return Some(json!({TAG: "plan_update", "plan": plan}));
    }
    (plan["type"] == "items").then(|| json!({TAG: "plan", "entries": plan["entries"]}))
}

/// v1's `session_message` is an upsert as v2's is, so an entry and its patch lower alike.
fn session_message(update: &Value) -> Value {
    let mut message = members(update, &MESSAGE_FIELDS);
    message.insert(TAG.into(), "session_message".into());
    Value::Object(message)
}

fn without_meta(update: &Value) -> Value {
    let mut update = update.clone();
    if let Some(members) = update.as_object_mut() {
        members.remove("_meta");
    }
    update
}

fn lowered_content(
    kind: &str,
    content: &[Value],
    terminals: &Terminals,
    shows: Shows,
) -> Vec<Value> {
    content
        .iter()
        .flat_map(|item| match item["type"].as_str() {
            Some("content") => vec![json!({"type": "content", "content": item["content"]})],
            Some("diff") => item["patch"]["text"]
                .as_str()
                .map(file_diffs)
                .unwrap_or_default(),
            Some("terminal") if shows.terminals => item["terminalId"]
                .as_str()
                .filter(|id| terminals.announced(id))
                .map(|id| json!({"type": "terminal", "terminalId": id}))
                .into_iter()
                .collect(),
            Some("terminal") => item["terminalId"]
                .as_str()
                .and_then(|id| terminals.console(id))
                .into_iter()
                .collect(),
            Some("session") if shows.subagents => {
                vec![json!({"type": "session", "sessionId": item["sessionId"]})]
            }
            _ => Vec::new(),
        })
        .filter(|item| {
            serde_json::from_value::<ToolCallContent>(item.clone())
                .map_err(|error| dropped(kind, &error))
                .is_ok()
        })
        .collect()
}

fn dropped(kind: &str, reason: &impl std::fmt::Display) {
    let what = format!("a {kind} update that does not read as ACP v1");
    super::dropped(&what, reason);
}

/// v2 carries a change as a git patch and v1 as a file's two texts, so each file's hunks
/// are read back into the lines they held before and after. A hunk carries only its
/// context, so the texts are snippets, as a v1 agent's often are.
fn file_diffs(patch: &str) -> Vec<Value> {
    let mut files: Vec<FileDiff> = Vec::new();
    let mut in_hunk = false;
    for line in patch.lines() {
        if line.starts_with("diff --git ") || (files.is_empty() && line.starts_with("--- ")) {
            files.push(FileDiff::default());
            in_hunk = false;
        }
        let Some(file) = files.last_mut() else {
            continue;
        };
        if line.starts_with("@@") {
            in_hunk = true;
        } else if !in_hunk {
            if let Some(path) = line.strip_prefix("--- ") {
                file.old_path = Some(path.to_owned());
            } else if let Some(path) = line.strip_prefix("+++ ") {
                file.new_path = Some(path.to_owned());
            }
        } else if let Some(text) = line.strip_prefix(' ') {
            file.old.push_str(text);
            file.old.push('\n');
            file.new.push_str(text);
            file.new.push('\n');
        } else if let Some(text) = line.strip_prefix('-') {
            file.old.push_str(text);
            file.old.push('\n');
        } else if let Some(text) = line.strip_prefix('+') {
            file.new.push_str(text);
            file.new.push('\n');
        }
    }
    files.into_iter().filter_map(FileDiff::lowered).collect()
}

#[derive(Debug, Default)]
struct FileDiff {
    old_path: Option<String>,
    new_path: Option<String>,
    old: String,
    new: String,
}

const NO_FILE: &str = "/dev/null";

impl FileDiff {
    fn lowered(self) -> Option<Value> {
        let created = self.old_path.as_deref() == Some(NO_FILE);
        let path = self
            .new_path
            .filter(|path| path != NO_FILE)
            .or(self.old_path.filter(|path| path != NO_FILE))?;
        let old_text = (!created).then_some(self.old);
        Some(json!({"type": "diff", "path": path, "oldText": old_text, "newText": self.new}))
    }
}

fn tag(value: &Value) -> Option<&str> {
    value.get(TAG).and_then(Value::as_str)
}

fn members(value: &Value, names: &[&str]) -> Map<String, Value> {
    names
        .iter()
        .filter_map(|name| Some(((*name).to_owned(), value.get(*name)?.clone())))
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64;

    use super::*;

    fn added(id: u64, body: Value) -> (Value, EntryMeta) {
        let meta = serde_json::from_value(json!({"id": id, "op": "add"})).expect("an entry");
        (body, meta)
    }

    fn mutation(op: &str, id: u64, update: Value) -> (Value, EntryMeta) {
        let meta = serde_json::from_value(json!({"id": id, "op": op, "at": 1})).expect("an entry");
        (update, meta)
    }

    fn lowered(lowering: &mut Lowering, mutation: (Value, EntryMeta)) -> Vec<Value> {
        lowered_showing(lowering, Shows::default(), mutation)
    }

    #[test]
    fn a_message_becomes_one_chunk_per_block() {
        let lowered = lowered(
            &mut Lowering::default(),
            added(
                1,
                json!({TAG: "agent_message", "messageId": "m1", "content": [
                    {"type": "text", "text": "a"}, {"type": "text", "text": "b"}
                ]}),
            ),
        );
        assert_eq!(lowered.len(), 2);
        assert_eq!(lowered[1][TAG], "agent_message_chunk");
        assert_eq!(lowered[1]["messageId"], "m1");
        assert_eq!(lowered[1]["content"]["text"], "b");
    }

    #[test]
    fn a_message_patch_has_no_v1_slot() {
        let mut lowering = Lowering::default();
        let patch = json!({TAG: "agent_message", "messageId": "m1", "content": [{"type": "text", "text": "new"}]});
        assert_eq!(
            lowered(&mut lowering, mutation("patch", 1, patch)),
            Vec::<Value>::new()
        );
    }

    #[test]
    fn a_tool_calls_chunk_resends_its_content_whole() {
        let mut lowering = Lowering::default();
        let call = lowered(
            &mut lowering,
            added(
                2,
                json!({TAG: "tool_call_update", "toolCallId": "c1", "title": "Read", "kind": "read",
                "status": "in_progress", "content": [{"type": "content", "content": {"type": "text", "text": "x"}}]}),
            ),
        );
        assert_eq!(call[0][TAG], "tool_call");
        assert_eq!(call[0]["status"], "in_progress");
        let grown = lowered(
            &mut lowering,
            mutation(
                "append",
                2,
                json!({TAG: "tool_call_content_chunk", "toolCallId": "c1",
                "content": {"type": "content", "content": {"type": "text", "text": "y"}}}),
            ),
        );
        assert_eq!(grown[0][TAG], "tool_call_update");
        assert_eq!(grown[0]["content"].as_array().map(Vec::len), Some(2));
        let done = lowered(
            &mut lowering,
            mutation(
                "patch",
                2,
                json!({TAG: "tool_call_update", "toolCallId": "c1", "status": "completed"}),
            ),
        );
        assert_eq!(done[0]["status"], "completed");
        assert!(done[0].get("content").is_none());
    }

    fn draws_terminals() -> Shows {
        Shows::drawing_terminals()
    }

    fn lowered_showing(
        lowering: &mut Lowering,
        shows: Shows,
        (update, meta): (Value, EntryMeta),
    ) -> Vec<Value> {
        lowering
            .lower(&update, Some(&meta), shows)
            .iter()
            .map(|update| serde_json::to_value(update).expect("serializes"))
            .collect()
    }

    fn terminal_call() -> (Value, EntryMeta) {
        added(
            4,
            json!({TAG: "tool_call_update", "toolCallId": "c2", "title": "Run",
            "content": [{"type": "terminal", "terminalId": "t1"}]}),
        )
    }

    fn terminal() -> (Value, EntryMeta) {
        added(
            3,
            json!({TAG: "terminal_update", "terminalId": "t1", "cwd": "/r"}),
        )
    }

    fn output(text: &str) -> (Value, EntryMeta) {
        mutation(
            "append",
            3,
            json!({TAG: "terminal_output_chunk", "terminalId": "t1", "data": BASE64.encode(text)}),
        )
    }

    fn exit(code: i64, text: &str) -> (Value, EntryMeta) {
        mutation(
            "patch",
            3,
            json!({TAG: "terminal_update", "terminalId": "t1",
            "output": {"data": BASE64.encode(text)}, "exitStatus": {"exitCode": code}}),
        )
    }

    fn terminal_content(terminals: &[&str]) -> Value {
        terminals
            .iter()
            .map(|id| json!({"type": "terminal", "terminalId": id}))
            .collect()
    }

    #[test]
    fn a_terminal_reaches_an_editor_drawing_them_through_its_call() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        assert_eq!(
            lowered_showing(&mut lowering, shows, terminal()),
            Vec::<Value>::new()
        );
        let call = lowered_showing(&mut lowering, shows, terminal_call());
        assert_eq!(call.len(), 1, "{call:?}");
        assert_eq!(call[0][TAG], "tool_call");
        assert_eq!(call[0]["content"], terminal_content(&["t1"]));
        assert_eq!(
            call[0]["_meta"],
            json!({"terminal_info": {"terminal_id": "t1", "cwd": "/r"}})
        );
        let first = lowered_showing(&mut lowering, shows, output("one\n"));
        assert_eq!(first[0][TAG], "tool_call_update");
        assert_eq!(
            first[0]["_meta"],
            json!({"terminal_output": {"terminal_id": "t1", "data": "one\n"}})
        );
        let last = lowered_showing(&mut lowering, shows, exit(3, "one\ntwo\n"));
        assert_eq!(
            last[0]["_meta"],
            json!({"terminal_output": {"terminal_id": "t1", "data": "two\n"},
            "terminal_exit": {"terminal_id": "t1", "exit_code": 3, "signal": null}})
        );
        assert!(last[0].get("content").is_none());
    }

    #[test]
    fn a_replayed_terminal_is_announced_on_its_call_and_read_on_an_update() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        lowered_showing(&mut lowering, shows, terminal());
        lowered_showing(&mut lowering, shows, output("one\n"));
        lowered_showing(&mut lowering, shows, exit(0, "one\n"));
        let replay = lowered_showing(&mut lowering, shows, terminal_call());
        assert_eq!(replay.len(), 2, "{replay:?}");
        assert_eq!(replay[0][TAG], "tool_call");
        assert_eq!(
            replay[0]["_meta"],
            json!({"terminal_info": {"terminal_id": "t1", "cwd": "/r"}})
        );
        assert_eq!(replay[1][TAG], "tool_call_update");
        assert_eq!(
            replay[1]["_meta"],
            json!({"terminal_output": {"terminal_id": "t1", "data": "one\n"},
            "terminal_exit": {"terminal_id": "t1", "exit_code": 0, "signal": null}})
        );
    }

    #[test]
    fn a_terminal_that_joins_a_call_already_shown_resends_the_call_with_it() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        lowered_showing(&mut lowering, shows, terminal());
        let call = added(
            4,
            json!({TAG: "tool_call_update", "toolCallId": "c2", "title": "Run", "status": "pending"}),
        );
        lowered_showing(&mut lowering, shows, call);
        let patched = lowered_showing(
            &mut lowering,
            shows,
            mutation(
                "patch",
                4,
                json!({TAG: "tool_call_update", "toolCallId": "c2", "status": "in_progress",
                "content": [{"type": "terminal", "terminalId": "t1"}]}),
            ),
        );
        assert_eq!(patched[0][TAG], "tool_call");
        assert_eq!(patched[0]["title"], "Run");
        assert_eq!(patched[0]["status"], "in_progress");
        assert_eq!(patched[0]["content"], terminal_content(&["t1"]));
        assert_eq!(patched[0]["_meta"]["terminal_info"]["terminal_id"], "t1");
    }

    #[test]
    fn each_terminal_a_call_names_is_announced() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        lowered_showing(&mut lowering, shows, terminal());
        lowered_showing(
            &mut lowering,
            shows,
            added(5, json!({TAG: "terminal_update", "terminalId": "t2"})),
        );
        let call = lowered_showing(
            &mut lowering,
            shows,
            added(
                6,
                json!({TAG: "tool_call_update", "toolCallId": "c3", "title": "Run",
                "content": [{"type": "terminal", "terminalId": "t1"},
                {"type": "terminal", "terminalId": "t2"}]}),
            ),
        );
        let announced: Vec<&Value> = call
            .iter()
            .map(|update| &update["_meta"]["terminal_info"]["terminal_id"])
            .collect();
        assert_eq!(announced, [&json!("t1"), &json!("t2")], "{call:?}");
    }

    #[test]
    fn a_terminal_holds_a_character_a_chunk_split() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        lowered_showing(&mut lowering, shows, terminal());
        lowered_showing(&mut lowering, shows, terminal_call());
        let bytes = |part: &[u8]| {
            mutation(
                "append",
                3,
                json!({TAG: "terminal_output_chunk", "terminalId": "t1", "data": BASE64.encode(part)}),
            )
        };
        let sent = |lowering: &mut Lowering, part: &[u8]| {
            lowered_showing(lowering, shows, bytes(part))
                .first()
                .map(|update| update["_meta"]["terminal_output"]["data"].clone())
        };
        assert_eq!(sent(&mut lowering, &"é".as_bytes()[..1]), None);
        assert_eq!(sent(&mut lowering, &"é".as_bytes()[1..]), Some(json!("é")));
        assert_eq!(sent(&mut lowering, &[0xff, 0xc3]), Some(json!("\u{fffd}")));
        assert_eq!(sent(&mut lowering, &[0xa9]), Some(json!("é")));
    }

    #[test]
    fn a_replaced_output_starts_the_terminal_over() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        lowered_showing(&mut lowering, shows, terminal());
        lowered_showing(&mut lowering, shows, terminal_call());
        lowered_showing(&mut lowering, shows, output("old"));
        let continued = lowered_showing(&mut lowering, shows, exit(0, "old new"));
        assert_eq!(
            continued[0]["_meta"]["terminal_output"]["data"], " new",
            "{continued:?}"
        );
        let replaced = lowered_showing(&mut lowering, shows, exit(0, "fresh"));
        assert_eq!(
            replaced[0]["_meta"]["terminal_output"]["data"], "\u{1b}cfresh",
            "{replaced:?}"
        );
        let cleared = lowered_showing(
            &mut lowering,
            shows,
            mutation(
                "patch",
                3,
                json!({TAG: "terminal_update", "terminalId": "t1", "output": null}),
            ),
        );
        assert_eq!(
            cleared[0]["_meta"]["terminal_output"]["data"], "\u{1b}c",
            "{cleared:?}"
        );
    }

    #[test]
    fn a_chunk_naming_another_terminal_is_ignored() {
        let mut lowering = Lowering::default();
        let shows = draws_terminals();
        lowered_showing(&mut lowering, shows, terminal());
        lowered_showing(&mut lowering, shows, terminal_call());
        let stray = mutation(
            "append",
            3,
            json!({TAG: "terminal_output_chunk", "terminalId": "t9", "data": BASE64.encode("x")}),
        );
        assert_eq!(
            lowered_showing(&mut lowering, shows, stray),
            Vec::<Value>::new()
        );
    }

    #[test]
    fn any_other_editor_reads_a_terminals_output_as_its_calls_content() {
        let mut lowering = Lowering::default();
        let shows = Shows::default();
        lowered_showing(&mut lowering, shows, terminal());
        let call = lowered_showing(&mut lowering, shows, terminal_call());
        assert!(call[0].get("content").is_none(), "{call:?}");
        assert!(call[0].get("_meta").is_none());
        let first = lowered_showing(&mut lowering, shows, output("one\n"));
        assert_eq!(
            first[0]["content"][0]["content"]["text"],
            "```console\none\n```"
        );
        let grown = lowered_showing(&mut lowering, shows, output("two ```\n"));
        assert_eq!(
            grown[0]["content"][0]["content"]["text"],
            "````console\none\ntwo ```\n````"
        );
        assert_eq!(
            lowered_showing(&mut lowering, shows, exit(0, "one\ntwo ```\n")),
            Vec::<Value>::new()
        );
    }

    #[test]
    fn a_long_output_is_resent_less_often_than_it_grows() {
        let mut lowering = Lowering::default();
        let shows = Shows::default();
        lowered_showing(&mut lowering, shows, terminal());
        lowered_showing(&mut lowering, shows, terminal_call());
        let line = "x".repeat(1023) + "\n";
        let resent = (0..64)
            .map(|_| lowered_showing(&mut lowering, shows, output(&line)).len())
            .sum::<usize>();
        assert!(resent < 40, "{resent} resends of 64 chunks");
        let finished = lowered_showing(&mut lowering, shows, exit(0, &line.repeat(64)));
        assert_eq!(finished.len(), 1, "the exit flushes what was held back");
    }

    #[test]
    fn a_terminal_recorded_after_its_call_is_shown_when_it_arrives() {
        let mut lowering = Lowering::default();
        lowered_showing(&mut lowering, Shows::default(), terminal_call());
        let shown = lowered_showing(&mut lowering, draws_terminals(), terminal());
        assert_eq!(shown[0][TAG], "tool_call");
        assert_eq!(shown[0]["toolCallId"], "c2");
        assert_eq!(shown[0]["_meta"]["terminal_info"]["terminal_id"], "t1");
    }

    #[test]
    fn a_diff_reads_back_into_its_two_texts() {
        let patch = "diff --git /r/a.rs /r/a.rs\n--- /r/a.rs\n+++ /r/a.rs\n@@ -1,2 +1,2 @@\n keep\n-old\n+new\n";
        assert_eq!(
            file_diffs(patch),
            vec![
                json!({"type": "diff", "path": "/r/a.rs", "oldText": "keep\nold\n", "newText": "keep\nnew\n"})
            ]
        );
        let created = "diff --git /r/b.rs /r/b.rs\nnew file mode 100644\n--- /dev/null\n+++ /r/b.rs\n@@ -0,0 +1 @@\n+fn b() {}\n";
        assert_eq!(
            file_diffs(created),
            vec![
                json!({"type": "diff", "path": "/r/b.rs", "oldText": null, "newText": "fn b() {}\n"})
            ]
        );
    }

    #[test]
    fn an_items_plan_lowers_and_a_markdown_one_does_not() {
        let mut lowering = Lowering::default();
        let items = lowered(
            &mut lowering,
            added(
                4,
                json!({TAG: "plan_update", "plan": {"type": "items", "planId": "p", "entries": [
                    {"content": "Parse", "priority": "high", "status": "pending"}
                ]}}),
            ),
        );
        assert_eq!(items[0][TAG], "plan");
        assert_eq!(items[0]["entries"][0]["content"], "Parse");
        let markdown = json!({TAG: "plan_update", "plan": {"type": "markdown", "planId": "q", "content": "# Plan"}});
        assert_eq!(
            lowered(&mut lowering, added(5, markdown)),
            Vec::<Value>::new()
        );
    }

    #[test]
    fn uniji_kinds_are_dropped() {
        let mut lowering = Lowering::default();
        for body in [
            json!({TAG: "_sh.uniji/turn_end", "stopReason": "end_turn"}),
            json!({TAG: "session_message", "messageId": "s", "content": []}),
        ] {
            assert_eq!(lowered(&mut lowering, added(6, body)), Vec::<Value>::new());
        }
    }

    #[test]
    fn another_sessions_message_reaches_an_editor_showing_sub_agents() {
        let shows = Shows::showing_subagents();
        let mut lowering = Lowering::default();
        let message = lowered_showing(
            &mut lowering,
            shows,
            added(
                1,
                json!({TAG: "session_message", "messageId": "m", "senderSessionId": "s2",
                    "content": [{"type": "text", "text": "Fix"}], "_meta": {"sh.uniji/x": 1}}),
            ),
        );
        assert_eq!(
            message,
            [
                json!({TAG: "session_message", "messageId": "m", "senderSessionId": "s2",
                "content": [{"type": "text", "text": "Fix"}]})
            ]
        );
        let grown = json!({TAG: "session_message_chunk", "messageId": "m",
            "content": {"type": "text", "text": " it"}});
        assert_eq!(
            lowered_showing(&mut lowering, shows, mutation("append", 1, grown.clone())),
            std::slice::from_ref(&grown)
        );
        let replaced = json!({TAG: "session_message", "messageId": "m",
            "content": [{"type": "text", "text": "Fix it"}]});
        assert_eq!(
            lowered_showing(&mut lowering, shows, mutation("patch", 1, replaced.clone())),
            [replaced]
        );
        assert_eq!(
            lowered(&mut lowering, mutation("append", 1, grown)),
            Vec::<Value>::new()
        );
    }

    #[test]
    fn only_a_think_call_names_a_sub_agent() {
        let shows = Shows::showing_subagents();
        let mut lowering = Lowering::default();
        let call = |id: &str, kind: &str| {
            json!({TAG: "tool_call_update", "toolCallId": id, "kind": kind, "title": "Map",
                "content": [{"type": "session", "sessionId": "c"}]})
        };
        let other = lowered_showing(&mut lowering, shows, added(1, call("a", "other")));
        assert_eq!(other[0]["content"][0]["sessionId"], "c");
        assert!(lowering.delegations().is_empty());

        lowered_showing(&mut lowering, shows, added(2, call("b", "think")));
        let delegations = lowering.delegations();
        assert_eq!(delegations[0].child, "c");
        assert_eq!(delegations[0].title.as_deref(), Some("Map"));

        let undeclared = lowered(&mut lowering, added(3, call("d", "think")));
        assert!(undeclared[0].get("content").is_none(), "{undeclared:?}");
        assert!(lowering.delegations().is_empty());
    }

    #[test]
    fn a_grouped_select_keeps_its_groups() {
        let answer = json!({"configOptions": [{
            "configId": "model", "name": "Model", "category": "model", "type": "select",
            "currentValue": "opus",
            "options": [
                {"groupId": "current", "name": "Current", "options": [{"value": "opus", "name": "Opus"}]},
                {"groupId": "older", "name": "Older", "options": [{"value": "old", "name": "Old"}]}
            ]
        }]});
        let lowered = config_options(&answer, Shows::default());
        let option: agent_client_protocol::v1::schema::SessionConfigOption =
            serde_json::from_value(lowered[0].clone()).expect("a v1 option");
        let value = serde_json::to_value(option).expect("serializes");
        assert_eq!(value["options"][1]["group"], "older", "{value}");
    }

    #[test]
    fn commands_lose_their_tags() {
        let update = json!({TAG: "available_commands_update", "availableCommands": [
            {"type": "command", "name": "review", "description": "Review", "input": {"type": "text", "hint": "what"}}
        ]});
        let lowered = Lowering::default().lower(&update, None, Shows::default());
        let value = serde_json::to_value(&lowered[0]).expect("serializes");
        assert_eq!(value["availableCommands"][0]["input"]["hint"], "what");
    }
}
