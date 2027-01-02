use serde_json::json;
use uniji_protocol::prompt::{file_uri, media_uri};

use super::*;
use crate::file_links::host_media_id;

const PULL: &str = "https://github.com/acme/app/pull/7";

fn entry(id: EntryId, body: &serde_json::Value) -> TranscriptEntry {
    serde_json::from_value(json!({
        "id": id, "turn": 1, "recordedAt": id * 1_000, "body": body,
    }))
    .expect("an entry")
}

fn marked(id: EntryId, text: &str, marks: &serde_json::Value) -> TranscriptEntry {
    entry(
        id,
        &json!({
            "sessionUpdate": "agent_message", "messageId": format!("m{id}"),
            "content": [{"type": "text", "text": text}],
            "_meta": {"sh.uniji/message": marks},
        }),
    )
}

fn said(id: EntryId, text: &str) -> TranscriptEntry {
    marked(id, text, &json!({}))
}

fn names_file(id: EntryId, path: &str, line: Option<u32>) -> TranscriptEntry {
    let mut named = json!({"start": 0, "end": 4, "uri": file_uri(Path::new(path))});
    if let Some(line) = line {
        named["line"] = json!(line);
    }
    marked(id, "that file", &json!({"links": [named]}))
}

fn attaches(id: EntryId, name: &str, media: &str, from: Option<&str>) -> TranscriptEntry {
    let mut link = json!({
        "type": "resource_link", "name": name, "uri": media_uri(media),
        "mimeType": "text/plain", "size": 12,
    });
    if let Some(path) = from {
        link["_meta"] = json!({"sh.uniji/media": {"path": path}});
    }
    entry(
        id,
        &json!({"sessionUpdate": "agent_message", "messageId": format!("m{id}"), "content": [link]}),
    )
}

fn item(label: &str, uri: &str) -> Reference {
    let mut item = Reference::new(ReferenceKind::Other("item".into()), label);
    item.uri = Some(uri.to_string());
    item
}

fn listed_in(messages: &[TranscriptEntry]) -> Vec<Reference> {
    list(messages, None, Vec::new()).references
}

fn labels(references: &[Reference]) -> Vec<&str> {
    references
        .iter()
        .map(|entry| entry.label.as_str())
        .collect()
}

#[test]
fn ten_mentions_of_one_address_are_one_entry_at_the_last() {
    let messages: Vec<_> = (1..=10)
        .map(|id| said(id, &format!("See {PULL}#note-{id}.")))
        .collect();
    let [only] = &listed_in(&messages)[..] else {
        panic!("one entry");
    };
    assert_eq!(only.label, "app#7");
    assert_eq!(only.glyph.as_deref(), Some("github"));
    assert_eq!(only.uri, Some(format!("{PULL}#note-10")));
    assert_eq!((only.entry_id, only.at), (Some(10), Some(10_000)));
}

#[test]
fn addresses_differ_by_their_path_and_query_and_not_by_their_hosts_case() {
    let read = listed_in(&[said(
        1,
        "https://Example.com https://example.com/ https://example.com/A \
         https://example.com/a https://example.com/a?b=1",
    )]);
    assert_eq!(
        read.iter()
            .filter_map(|entry| entry.uri.as_deref())
            .collect::<Vec<_>>(),
        [
            "https://example.com/a?b=1",
            "https://example.com/a",
            "https://example.com/A",
            "https://example.com/",
        ]
    );
}

#[test]
fn an_address_no_rule_knows_is_listed_under_its_host() {
    let read = listed_in(&[
        said(1, "https://someone:secret@Docs.Example.com:8443/guide?x"),
        said(2, "https://github.com/acme/app/pull/7/files"),
    ]);
    assert_eq!(labels(&read), ["github.com", "docs.example.com:8443"]);
    assert!(read.iter().all(|entry| entry.glyph.is_none()));
}

#[test]
fn a_mark_a_message_carries_names_an_address_named_later_without_one() {
    let read = listed_in(&[
        marked(
            1,
            "SHOP-1",
            &json!({"externalLinks": [{
                "start": 0, "end": 6, "url": "https://tracker.example/1",
                "label": "SHOP-1", "glyph": "tracker", "rule": "tracker",
            }]}),
        ),
        said(2, "https://tracker.example/1"),
    ]);
    assert_eq!(labels(&read), ["SHOP-1"]);
    assert_eq!(read[0].glyph.as_deref(), Some("tracker"));
    assert_eq!(read[0].entry_id, Some(2));
}

#[test]
fn an_address_in_code_is_left_out() {
    let read = listed_in(&[said(
        1,
        "`https://a.example/x`\n\n```\nhttps://b.example/y\n```\n\nhttps://c.example/z",
    )]);
    assert_eq!(labels(&read), ["c.example"]);
}

#[test]
fn a_prompt_is_read_and_a_thought_a_tool_call_and_another_sessions_message_are_not() {
    let content = json!([{"type": "text", "text": "https://a.example"}]);
    let read = listed_in(&[
        entry(
            1,
            &json!({"sessionUpdate": "agent_thought", "messageId": "t", "content": content}),
        ),
        entry(
            2,
            &json!({"sessionUpdate": "tool_call_update", "toolCallId": "c",
                   "title": "https://b.example",
                   "content": [{"type": "content", "content": content[0]}]}),
        ),
        entry(
            3,
            &json!({"sessionUpdate": "session_message", "messageId": "s",
                   "senderSessionId": "9", "content": [{"type": "text", "text": "https://d.example"}]}),
        ),
        entry(
            4,
            &json!({"sessionUpdate": "user_message", "messageId": "u",
                   "content": [{"type": "text", "text": "https://c.example"}]}),
        ),
    ]);
    assert_eq!(labels(&read), ["c.example"]);
}

#[test]
fn a_file_named_at_two_lines_is_one_entry_at_the_last() {
    let read = listed_in(&[
        names_file(1, "/work/app/lib.rs", Some(3)),
        names_file(2, "/work/app/lib.rs", Some(9)),
        names_file(3, "/work/app/other/lib.rs", None),
    ]);
    assert_eq!(labels(&read), ["lib.rs", "lib.rs"]);
    assert_eq!(read[1].path.as_deref(), Some(Path::new("/work/app/lib.rs")));
    assert_eq!((read[1].line, read[1].entry_id), (Some(9), Some(2)));
}

#[test]
fn an_attached_file_is_one_entry_with_its_mentions_before_and_after() {
    for messages in [
        [
            attaches(1, "out.txt", "0a", Some("/work/out.txt")),
            names_file(2, "/work/out.txt", Some(4)),
        ],
        [
            names_file(1, "/work/out.txt", Some(4)),
            attaches(2, "out.txt", "0a", Some("/work/out.txt")),
        ],
    ] {
        let [only] = &listed_in(&messages)[..] else {
            panic!("one entry");
        };
        assert_eq!(only.kind, ReferenceKind::AttachedFile);
        assert_eq!(only.uri, Some(media_uri("0a")));
        assert_eq!((only.size, only.line), (Some(12), None));
        assert_eq!(only.entry_id, Some(2));
    }
}

#[test]
fn an_attached_file_whose_path_was_not_kept_is_listed_by_its_address() {
    let read = listed_in(&[
        attaches(1, "a.txt", "0a", None),
        attaches(2, "a.txt", "0b", None),
        attaches(3, "a.txt", "0a", None),
    ]);
    assert_eq!(read.len(), 2);
    assert_eq!((read[0].entry_id, read[1].entry_id), (Some(3), Some(2)));
}

#[test]
fn files_attached_in_one_message_keep_their_order() {
    let blocks: Vec<_> = (0..8)
        .map(|n| {
            json!({"type": "resource_link", "name": format!("{n}.png"),
                   "uri": media_uri(&format!("{n:064x}"))})
        })
        .collect();
    let message = entry(
        1,
        &json!({"sessionUpdate": "agent_message", "messageId": "m", "content": blocks}),
    );
    let read = listed_in(&[message]);
    let last_first: Vec<_> = (0..8).rev().map(|n| format!("{n}.png")).collect();
    assert_eq!(labels(&read), last_first);
}

#[test]
fn a_label_never_holds_a_password() {
    let hosts = [
        ("https://user:pass@a.example:8080/x", vec!["a.example:8080"]),
        ("http://[::1]:80/x", vec!["[::1]:80"]),
        ("https://user:pa#ss@a.example/x", vec![]),
        ("https://user:pa/ss@a.example/x", vec![]),
    ];
    for (url, expected) in hosts {
        assert_eq!(labels(&listed_in(&[said(1, url)])), expected, "{url}");
    }
}

#[test]
fn a_picture_named_in_text_is_a_file_by_its_path() {
    let uri = media_uri(&host_media_id(Path::new("/work/a.png")));
    let read = listed_in(&[marked(
        1,
        "a.png",
        &json!({"links": [{"start": 0, "end": 5, "uri": uri, "mimeType": "image/png"}]}),
    )]);
    assert_eq!(read[0].kind, ReferenceKind::File);
    assert_eq!(read[0].path.as_deref(), Some(Path::new("/work/a.png")));
    assert_eq!(read[0].mime_type.as_deref(), Some("image/png"));
}

#[test]
fn a_session_named_twice_is_one_entry() {
    let names = json!({"sessionLinks": [{"start": 0, "end": 2, "sessionId": "s2"}]});
    let read = listed_in(&[marked(1, "s2", &names), marked(2, "s2", &names)]);
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].kind, ReferenceKind::Session);
    assert_eq!(read[0].session_id.as_deref(), Some("s2"));
    assert_eq!(read[0].entry_id, Some(2));
}

#[test]
fn an_item_stands_for_the_link_with_its_address_and_keeps_its_last_mention() {
    let messages = [said(1, PULL), said(2, "https://a.example")];
    let contributed = vec![item("shop #7", PULL), item("shop #8", "https://b.example")];
    let read = list(&messages, None, contributed).references;
    assert_eq!(labels(&read), ["a.example", "shop #7", "shop #8"]);
    assert_eq!((read[1].entry_id, read[1].at), (Some(1), Some(1_000)));
    assert_eq!((read[2].entry_id, read[2].at), (None, None));

    let without = listed_in(&messages);
    assert_eq!(labels(&without), ["a.example", "app#7"]);
}

#[test]
fn an_address_still_being_written_waits_for_its_end() {
    let messages = [
        said(1, "https://a.example"),
        said(2, "https://b.example/pa"),
    ];
    let read = list(&messages, Some(2), Vec::new()).references;
    assert_eq!(labels(&read), ["a.example"]);
}

#[test]
fn past_the_limit_the_oldest_mentions_are_left_out() {
    let mut messages = vec![attaches(1, "kept.txt", "0a", None)];
    messages.extend((2..=600).map(|id| said(id, &format!("https://a.example/{id}"))));
    let read = list(&messages, None, vec![item("shop #7", PULL)]);
    assert!(read.truncated);
    assert_eq!(read.references.len(), MAX_REFERENCES);
    let of = |label: &str| {
        read.references
            .iter()
            .filter(|entry| entry.label == label)
            .count()
    };
    assert_eq!((of("kept.txt"), of("shop #7")), (1, 1));
    let oldest = read
        .references
        .iter()
        .rfind(|entry| entry.label == "a.example");
    assert_eq!(oldest.and_then(|entry| entry.entry_id), Some(103));

    let whole = list(&messages[..400], None, Vec::new());
    assert!(!whole.truncated);
}

#[test]
fn what_is_kept_first_is_listed_even_past_the_limit() {
    let contributed = (0..=MAX_REFERENCES)
        .map(|n| item("item", &format!("https://b.example/{n}")))
        .collect();
    let read = list(&[said(1, "https://a.example")], None, contributed);
    assert_eq!(read.references.len(), MAX_REFERENCES + 1);
    assert!(read.truncated);
}

#[test]
fn a_check_says_whether_the_list_changed_and_sends_none() {
    let before = || list(&[said(1, "https://a.example")], None, Vec::new());
    let mut params = SessionReferencesRequest::new("s1");
    let first = answer(&params, before()).expect("answers");
    assert_eq!(first.references.as_ref().map(Vec::len), Some(1));
    assert_eq!(first.outdated, None);

    params.check = Some(first.revision.clone());
    let same = answer(&params, before()).expect("answers");
    assert_eq!((same.outdated, same.references), (Some(false), None));

    let after = list(
        &[said(1, "https://a.example"), said(2, "https://b.example")],
        None,
        Vec::new(),
    );
    let moved = answer(&params, after).expect("answers");
    assert_eq!((moved.outdated, moved.references), (Some(true), None));
    assert_ne!(moved.revision, first.revision);
}
