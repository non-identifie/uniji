//! The rules of the specification's pages the canonical frames are held to: which
//! push carries `seq` and `topic` (`subscriptions.md`, "Sequence numbers"), which status a
//! row states (`session-state.md`, "Where a client reads it"), what a transcript
//! entry may say (`transcript.md`), and the order a form names (`elicitation.md`).

use super::*;

const MIN_PUSHES: usize = 32;

/// The pushes `subscriptions.md` tables as carrying no `seq`.
const LIVE_ONLY: &[&str] = &[
    "push._sh.uniji-agents-changed",
    "push._sh.uniji-backend-changed",
    "push._sh.uniji-elicitation-requested",
    "push._sh.uniji-elicitation-requested.url",
    "push._sh.uniji-elicitation-resolved",
    "push._sh.uniji-permission-requested",
    "push._sh.uniji-permission-resolved",
    "push._sh.uniji-server-stopping",
    "push._sh.uniji-session-transcript_replaced",
    "push.session-update.available-commands-update",
    "push.session-update.cursor-update",
    "push.session-update.notice",
    "push.session-update.plan-removed",
    "push.session-update.prompt-suggestions-update",
    "push.session-update.replay-complete",
    "push.session-update.session-rewound",
    "push.session-update.state-update",
    "push.session-update.usage-update",
];

const SEQ_HOME: &str = "/params/_meta/sh.uniji~1seq";
const SEQ_MEMBERS: [&str; 2] = ["seq", "topic"];

fn forms(value: &Value, found: &mut Vec<Value>) {
    match value {
        Value::Object(members) => {
            found.extend(members.get("requestedSchema").cloned());
            members.values().for_each(|member| forms(member, found));
        }
        Value::Array(items) => items.iter().for_each(|item| forms(item, found)),
        _ => {}
    }
}

fn order_problem(form: &Value) -> Option<String> {
    let mut named: Vec<&str> = form["_meta"]["sh.uniji/form"]["order"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    named.sort_unstable();
    let mut asked: Vec<&str> = form["properties"]
        .as_object()
        .expect("properties are an object")
        .keys()
        .map(String::as_str)
        .collect();
    asked.sort_unstable();
    (named != asked).then(|| format!("names {named:?} of {asked:?}"))
}

#[test]
fn a_form_names_every_property_once_in_its_order() {
    let mut found = Vec::new();
    for frame in frames::frames().values() {
        forms(frame, &mut found);
    }
    assert!(found.len() >= 4, "read only {} forms", found.len());
    let problems: Vec<String> = found.iter().filter_map(order_problem).collect();
    assert_eq!(problems, Vec::<String>::new());

    let mut twice = found[0].clone();
    twice["_meta"]["sh.uniji/form"]["order"][1] = json!("mode");
    let mut without = found[0].clone();
    without["_meta"] = json!({});
    for broken in [twice, without] {
        assert!(order_problem(&broken).is_some(), "{broken}");
    }
}

fn pushes() -> Vec<(String, Value)> {
    frames::frames()
        .into_iter()
        .filter(|(name, _)| name.starts_with("push."))
        .collect()
}

fn push(name: &str) -> Value {
    pushes()
        .into_iter()
        .find_map(|(named, frame)| (named == name).then_some(frame))
        .unwrap_or_else(|| panic!("no frame {name}"))
}

fn event_of(frame: &Value) -> Event {
    let method = frame["method"].as_str().expect("a push names its method");
    let mut params = frame["params"].clone();
    if let Some(meta) = params.get_mut("_meta").and_then(Value::as_object_mut) {
        meta.remove(uniji_protocol::meta::key::SEQ);
    }
    Event::from_notification(method, params)
        .unwrap_or_else(|| panic!("{method} is no event"))
        .expect("a push decodes as its event")
}

/// Every place under `params` holding a `seq` or a `topic`, wherever it sits.
fn stamps(frame: &Value) -> Vec<String> {
    let params = frame["params"].as_object().expect("params are an object");
    let mut homes = vec!["/params".to_string()];
    if let Some(meta) = params.get("_meta").and_then(Value::as_object) {
        homes.extend(
            meta.keys()
                .map(|key| format!("/params/_meta/{}", key.replace('/', "~1"))),
        );
    }
    homes
        .iter()
        .flat_map(|home| SEQ_MEMBERS.map(|member| format!("{home}/{member}")))
        .filter(|pointer| frame.pointer(pointer).is_some())
        .collect()
}

fn sequencing_problem(name: &str, frame: &Value) -> Option<String> {
    let event = event_of(frame);
    let sequenced = event.is_recorded()
        || matches!(
            event.topic(),
            Some(Topic::Sessions | Topic::Accounts | Topic::Auth)
        );
    let expected = if sequenced {
        SEQ_MEMBERS
            .map(|member| format!("{SEQ_HOME}/{member}"))
            .to_vec()
    } else {
        Vec::new()
    };
    let carried = stamps(frame);
    (carried != expected).then(|| format!("{name} carries {carried:?}, not {expected:?}"))
}

#[test]
fn a_push_carries_seq_and_topic_only_where_its_event_is_sequenced() {
    let pushes = pushes();
    assert!(
        pushes.len() >= MIN_PUSHES,
        "read only {} pushes",
        pushes.len()
    );
    let problems: Vec<String> = pushes
        .iter()
        .filter_map(|(name, frame)| sequencing_problem(name, frame))
        .collect();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn the_pushes_without_seq_are_the_ones_the_page_tables() {
    let unsequenced: Vec<String> = pushes()
        .into_iter()
        .filter(|(_, frame)| stamps(frame).is_empty())
        .map(|(name, _)| name)
        .collect();
    assert_eq!(unsequenced, LIVE_ONLY);
}

#[test]
fn a_live_only_push_given_seq_or_topic_is_reported() {
    for name in LIVE_ONLY {
        for (member, value) in [("seq", json!(1)), ("topic", json!("session:s1"))] {
            let mut at_root = push(name);
            at_root["params"][member] = value.clone();
            let mut in_meta = push(name);
            in_meta["params"]["_meta"]["sh.uniji/seq"][member] = value;
            for (home, frame) in [("the root", at_root), ("_meta", in_meta)] {
                assert!(
                    sequencing_problem(name, &frame).is_some(),
                    "{name} passes with `{member}` in {home}"
                );
            }
        }
    }
}

#[test]
fn a_sequenced_push_without_seq_or_with_one_at_the_root_is_reported() {
    for name in [
        "push._sh.uniji-session-changed",
        "push._sh.uniji-session-deleted",
        "push.session-update.config-option-update",
        "push.session-update.entry.agent-message",
    ] {
        let mut bare = push(name);
        bare["params"]["_meta"]["sh.uniji/seq"]
            .as_object_mut()
            .expect("a sequenced push carries sh.uniji/seq")
            .remove("seq");
        let mut twice = push(name);
        twice["params"]["seq"] = json!(1);
        for frame in [bare, twice] {
            assert!(sequencing_problem(name, &frame).is_some(), "{name} passes");
        }
    }
}

fn stated_status(row: &Value) -> Option<SessionState> {
    row.pointer("/_meta/sh.uniji~1session/state")
        .map(|status| serde_json::from_value(status.clone()).expect("a status"))
}

#[test]
fn a_pushed_row_and_a_listed_row_state_their_status() {
    let pushed: Vec<Option<SessionState>> = pushes()
        .into_iter()
        .filter_map(|(_, frame)| frame["params"].get("session").map(stated_status))
        .collect();
    assert_ne!(pushed, []);
    assert!(pushed.iter().all(Option::is_some), "{pushed:?}");

    let listed = frames::frames()
        .into_iter()
        .find_map(|(name, frame)| (name == "response.session-list").then_some(frame))
        .expect("the list frame");
    let rows = listed["result"]["sessions"].as_array().expect("rows");
    assert_ne!(rows, &[] as &[Value]);
    for row in rows {
        assert!(stated_status(row).is_some(), "{row}");
    }
}

const MIN_ENTRY_PUSHES: usize = 13;

struct Entry {
    frame: String,
    id: u64,
    turn: u64,
    updated_at: u64,
    body: Value,
}

impl Entry {
    fn read(frame: &str, members: &Value, body: &Value) -> Self {
        let number = |key: &str| {
            members[key]
                .as_u64()
                .unwrap_or_else(|| panic!("{frame} has no `{key}`"))
        };
        Self {
            frame: frame.to_string(),
            id: number("id"),
            turn: number("turn"),
            updated_at: number("updatedAt"),
            body: body.clone(),
        }
    }

    fn tag(&self) -> &str {
        self.body["sessionUpdate"]
            .as_str()
            .expect("a body is tagged")
    }
}

fn new_entries() -> Vec<Entry> {
    let mut entries: Vec<Entry> = pushes()
        .iter()
        .filter_map(|(name, frame)| {
            let members = frame.pointer("/params/_meta/sh.uniji~1entry")?;
            (members["op"] == "add").then(|| Entry::read(name, members, &frame["params"]["update"]))
        })
        .collect();
    entries.sort_by_key(|entry| entry.id);
    entries
}

fn new_entry(name: &str) -> Entry {
    new_entries()
        .into_iter()
        .find(|entry| entry.frame == format!("push.session-update.entry.{name}"))
        .unwrap_or_else(|| panic!("no entry frame {name}"))
}

fn snapshot(frame: &str) -> Vec<Entry> {
    let transcript = frames::frames()[frame]["result"]["transcript"].clone();
    transcript
        .as_array()
        .unwrap_or_else(|| panic!("{frame} holds no transcript"))
        .iter()
        .map(|entry| Entry::read(frame, entry, &entry["body"]))
        .collect()
}

fn turn_problems(entries: &[Entry]) -> Vec<String> {
    let mut expected = 0;
    let mut problems = Vec::new();
    for entry in entries {
        if entry.turn != expected {
            problems.push(format!(
                "{} entry {} is turn {}, not {expected}",
                entry.frame, entry.id, entry.turn
            ));
        }
        expected = entry.turn + u64::from(entry.tag() == "_sh.uniji/turn_end");
    }
    problems
}

fn new_entry_problem(entry: &Entry) -> Option<String> {
    (entry.updated_at != 0).then(|| {
        format!(
            "{} is a new entry with updatedAt {}",
            entry.frame, entry.updated_at
        )
    })
}

/// When the last patch a held entry shows was made, by `transcript.md`'s "Time".
fn held_entry_problem(entry: &Entry) -> Option<String> {
    let carries = |pointer: &str| entry.body.pointer(pointer).is_some();
    let decided_at = entry.body["decidedAt"].as_u64().unwrap_or_default();
    let linked = carries("/_meta/sh.uniji~1message/links")
        || carries("/locations/0/_meta/sh.uniji~1location");
    let never_patched = matches!(entry.tag(), "_sh.uniji/error" | "_sh.uniji/turn_end");
    let obeys = match entry.updated_at {
        0 => decided_at == 0 && !linked,
        at => !never_patched && at >= decided_at,
    };
    (!obeys).then(|| {
        format!(
            "{} entry {} ({}) holds updatedAt {}",
            entry.frame,
            entry.id,
            entry.tag(),
            entry.updated_at
        )
    })
}

/// The members of `sh.uniji/message` each kind carries.
fn marks_of(tag: &str) -> &'static [&'static str] {
    match tag {
        "user_message" => &["delivery", "externalLinks"],
        "agent_message" => &["links", "sessionLinks", "externalLinks"],
        "agent_thought" => &["progressUpdate"],
        _ => &[],
    }
}

fn link_names_text(text: &str, link: &Value) -> bool {
    let offset = |key: &str| usize::try_from(link[key].as_u64()?).ok();
    offset("start")
        .zip(offset("end"))
        .and_then(|(start, end)| text.get(start..end))
        .is_some_and(|span| !span.is_empty())
}

fn mark_problems(entry: &Entry) -> Vec<String> {
    let Some(marks) = entry.body.pointer("/_meta/sh.uniji~1message") else {
        return Vec::new();
    };
    let allowed = marks_of(entry.tag());
    let mut problems: Vec<String> = marks
        .as_object()
        .expect("sh.uniji/message is an object")
        .keys()
        .filter(|mark| !allowed.contains(&mark.as_str()))
        .map(|mark| format!("{} carries `{mark}` on {}", entry.frame, entry.tag()))
        .collect();
    let text: String = entry.body["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|block| block["text"].as_str())
        .collect();
    let links = ["links", "sessionLinks", "externalLinks"]
        .into_iter()
        .flat_map(|mark| marks[mark].as_array().into_iter().flatten());
    problems.extend(
        links
            .filter(|link| !link_names_text(&text, link))
            .map(|link| format!("{} links outside its text: {link}", entry.frame)),
    );
    problems
}

#[test]
fn every_new_entry_obeys_the_transcript_page() {
    let entries = new_entries();
    assert!(
        entries.len() >= MIN_ENTRY_PUSHES,
        "read only {} entry pushes",
        entries.len()
    );
    let mut problems = turn_problems(&entries);
    problems.extend(entries.iter().filter_map(new_entry_problem));
    problems.extend(entries.iter().flat_map(mark_problems));
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn every_entry_of_a_snapshot_obeys_the_transcript_page() {
    let mut problems = Vec::new();
    for (frame, held) in [
        ("response._sh.uniji-session-open", MIN_ENTRY_PUSHES),
        ("response._sh.uniji-session-page", 2),
    ] {
        let entries = snapshot(frame);
        assert!(entries.len() >= held, "{frame} holds {}", entries.len());
        problems.extend(turn_problems(&entries));
        problems.extend(entries.iter().filter_map(held_entry_problem));
        problems.extend(entries.iter().flat_map(mark_problems));
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn a_held_entry_that_moved_at_no_time_is_reported() {
    let patched = [
        "_sh.uniji/permission",
        "_sh.uniji/elicitation",
        "agent_message",
        "tool_call_update",
    ];
    let mut reported = Vec::new();
    for mut entry in snapshot("response._sh.uniji-session-open") {
        entry.updated_at = 0;
        if held_entry_problem(&entry).is_some() {
            reported.push(entry.tag().to_string());
        }
    }
    reported.sort_unstable();
    let mut expected = patched.map(String::from);
    expected.sort_unstable();
    assert_eq!(reported, expected);
}

#[test]
fn a_held_entry_never_patched_that_moved_is_reported() {
    for name in ["error", "turn-end"] {
        let mut entry = new_entry(name);
        entry.updated_at = 1;
        assert!(held_entry_problem(&entry).is_some(), "{name} passes");
    }
}

#[test]
fn each_mark_is_shown_on_the_kind_that_carries_it() {
    for (name, mark) in [
        ("user-message", "delivery"),
        ("agent-message", "links"),
        ("agent-message", "sessionLinks"),
        ("agent-message", "externalLinks"),
        ("user-message", "externalLinks"),
        ("agent-thought", "progressUpdate"),
    ] {
        let entry = new_entry(name);
        assert!(
            entry.body["_meta"]["sh.uniji/message"].get(mark).is_some(),
            "{name} shows no {mark}"
        );
    }
}

#[test]
fn each_state_the_transcript_page_forbids_is_reported() {
    let mut first = new_entry("user-message");
    first.turn = 1;
    assert_eq!(turn_problems(&[first]).len(), 1);

    let end = new_entry("turn-end");
    let mut after = new_entry("plan-update-markdown");
    after.turn = end.turn;
    assert_eq!(turn_problems(&[end, after]).len(), 1);

    let mut moved = new_entry("agent-message");
    moved.updated_at = 1;
    assert!(new_entry_problem(&moved).is_some());

    for (name, mark, value) in [
        ("user-message", "progressUpdate", json!(true)),
        ("agent-message", "progressUpdate", json!(true)),
        ("agent-message", "delivery", json!({"name": "nightly"})),
        ("agent-thought", "delivery", json!({"name": "nightly"})),
        ("agent-thought", "links", json!([])),
        ("user-message", "links", json!([])),
        ("agent-thought", "sessionLinks", json!([])),
        ("user-message", "sessionLinks", json!([])),
        ("agent-thought", "externalLinks", json!([])),
        (
            "user-message",
            "externalLinks",
            json!([{"start": 0, "end": 9999, "url": "https://example.com"}]),
        ),
        (
            "agent-message",
            "sessionLinks",
            json!([{"start": 0, "end": 9999, "sessionId": "s2"}]),
        ),
        (
            "agent-message",
            "links",
            json!([{"start": 0, "end": 9999, "uri": "uniji://file/a"}]),
        ),
    ] {
        let mut entry = new_entry(name);
        entry.body["_meta"]["sh.uniji/message"][mark] = value;
        assert_eq!(mark_problems(&entry).len(), 1, "{mark} on {name}");
    }
}

#[test]
fn the_error_frame_is_the_unknown_session_refusal() {
    let frame = &frames::frames()["response.error"];
    assert_eq!(
        frame["error"],
        json!({
            "code": error_code::RESOURCE_NOT_FOUND,
            "message": "unknown session s9",
            "data": {"sessionId": "s9"},
        })
    );
}

#[test]
fn the_initialize_frame_names_no_particular_server() {
    let frame = &frames::frames()["response.initialize"];
    assert_eq!(frame["result"]["info"]["name"], "example-server");
}
