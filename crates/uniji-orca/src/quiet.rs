//! Whether a bot's run ended on `NO_REPLY`, which only the chat's journal says: a status row
//! carries an earlier reply instead, or none. The Orca backend page § Unread

use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use serde_json::{Value, json};
use tokio::sync::Notify;
use uniji_server::list_feed::ListFeed;

use crate::journal;
use crate::link::Link;
use crate::list::{Sessions, publish};
use crate::teardown::Teardown;

const MARKER: &str = "NO_REPLY";
/// The characters a model may glue onto the marker. `MARKER_TAIL` in `bot-quiet-result.ts`
const GLUED: usize = 16;
const JUDGE_WAIT: Duration = Duration::from_secs(8);
const PAGE: u64 = 200;
const PAGES: usize = 5;

/// A home chat's run that ended, not yet known to be quiet or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ended {
    pub(crate) session_id: String,
    pub(crate) turn_end: u64,
    /// How many times the chat had been rewound, which a reading must still find true.
    pub(crate) rewinds: u32,
}

/// Settles each run `sessions` holds unjudged, before any client reads the rows.
pub(crate) async fn settle(link: &Link, sessions: &mut Sessions) {
    let mut judging: FuturesUnordered<_> = sessions
        .take_ended()
        .into_iter()
        .map(|ended| judge(link, ended))
        .collect();
    while let Some((ended, quiet)) = judging.next().await {
        sessions.judged(&ended, quiet);
    }
}

/// Judges each run that ends from now on, until the hub is dropped.
pub(crate) async fn follow(
    link: Arc<Link>,
    sessions: Weak<ListFeed<Sessions>>,
    woken: Arc<Notify>,
) {
    let mut judging = FuturesUnordered::new();
    loop {
        tokio::select! {
            () = woken.notified() => {
                let Some(sessions) = sessions.upgrade() else {
                    return;
                };
                let ended = sessions.lock().take_ended();
                judging.extend(ended.into_iter().map(|ended| judge(&link, ended)));
            }
            Some((ended, quiet)) = judging.next() => {
                let Some(sessions) = sessions.upgrade() else {
                    return;
                };
                publish(&sessions, |rows| rows.judged(&ended, quiet));
            }
        }
    }
}

async fn judge(link: &Link, ended: Ended) -> (Ended, bool) {
    let quiet = tokio::time::timeout(JUDGE_WAIT, read(link, &ended))
        .await
        .unwrap_or_default();
    (ended, quiet)
}

/// Reads back to the run's own record; a run whose record is not found is not known to be quiet.
async fn read(link: &Link, ended: &Ended) -> bool {
    let mut items: Vec<Value> = Vec::new();
    let mut params = json!({"sessionId": ended.session_id, "direction": "tail", "limit": PAGE});
    for _ in 0..PAGES {
        let mut read = match link.request("agentSession.history", &params).await {
            Ok(read) if read["ok"] == true => read,
            Ok(_) => return false,
            Err(error) => {
                tracing::debug!(%error, "reading whether a bot's run was quiet");
                return false;
            }
        };
        let page = &mut read["page"];
        let Value::Array(mut older) = page["items"].take() else {
            return false;
        };
        older.append(&mut items);
        items = older;
        if let Some(quiet) = was_quiet(&items, ended.turn_end) {
            return quiet;
        }
        if page["hasOlder"] != true || !page["window"]["oldest"].is_object() {
            return false;
        }
        params["direction"] = "before".into();
        params["cursor"] = page["window"]["oldest"].take();
    }
    false
}

/// Whether the run that ended at `turn_end` succeeded with nothing said, as
/// `structuredAgentSessionTurnReply` reads it; `None` when `items` do not hold its record.
fn was_quiet(items: &[Value], turn_end: u64) -> Option<bool> {
    let record = items
        .iter()
        .rfind(|item| item["body"]["kind"] == "turn" && ended_at(item) == Some(turn_end))?;
    if record["body"]["state"] != "completed" || record["body"]["outcome"] != "success" {
        return Some(false);
    }
    let run = items.iter().rev().filter(|item| {
        journal::is_root(item) && item["turnScope"]["turnItemId"] == record["itemId"]
    });
    let mut quiet = false;
    // Words before a call are commentary on the way to the answer, not the answer.
    let mut before_work = false;
    let mut teardown = Teardown::default();
    for item in run {
        let body = &item["body"];
        match body["kind"].as_str() {
            Some("diff") => before_work = true,
            Some("tool-call") => before_work = before_work || !teardown.takes(body),
            Some("status") if is_reply_boundary(body) => {
                before_work = false;
                teardown = Teardown::default();
            }
            Some("message") if body["role"] == "user" && !quiet => return Some(false),
            Some("message") if asks(body) => return Some(false),
            Some("message") if body["role"] == "assistant" => {
                let said = journal::prose(body);
                if is_marker(&said) {
                    quiet = true;
                } else if !said.trim().is_empty() {
                    before_work |= teardown.only_looks();
                    if !before_work {
                        return Some(false);
                    }
                }
            }
            _ => {}
        }
    }
    Some(quiet)
}

/// `turnEndedAt` in `structured-agent-session-latest-request.ts`, which dates an idle row.
fn ended_at(item: &Value) -> Option<u64> {
    item["recoveredAt"]
        .as_u64()
        .or_else(|| item["body"]["completedAt"].as_u64())
        .or_else(|| item["observedAt"].as_u64())
}

/// The end of a reply that a wakeup in the same turn follows. `agent-session-reply-boundary.ts`
fn is_reply_boundary(body: &Value) -> bool {
    body["providerFrame"]["provider"] == "orca" && body["providerFrame"]["kind"] == "reply-boundary"
}

/// Codex's question that waits on no answer, which is asked however the run goes on.
fn asks(body: &Value) -> bool {
    body["blocks"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|block| block["name"] == "request_user_input_async")
}

/// `isQuietBotResult` in `bot-quiet-result.ts`: nothing but lines of the marker, each dressed in
/// Markdown or with a short token glued on.
fn is_marker(said: &str) -> bool {
    let mut lines = said
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .peekable();
    lines.peek().is_some() && lines.all(is_marker_line)
}

fn is_marker_line(line: &str) -> bool {
    let Some(tail) = line
        .trim_start_matches(['`', '*', '_'])
        .strip_prefix(MARKER)
    else {
        return false;
    };
    let dressing = tail.chars().all(|c| "`*_.!".contains(c));
    let glued = !tail.starts_with('_') && tail.chars().count() <= GLUED;
    !tail.contains(char::is_whitespace) && (dressing || glued)
}

#[cfg(test)]
mod tests {
    use super::*;

    const END: u64 = 50;

    #[test]
    fn a_marker_is_read_through_its_dressing_and_a_glued_token() {
        for said in [
            "NO_REPLY",
            " **NO_REPLY**\n",
            "`NO_REPLY`.",
            "NO_REPLY!",
            "NO_REPLYgm",
            "NO_REPLY志",
            "NO_REPLYgm\n\nNO_REPLY",
            "NO_REPLY0123456789abcdef",
        ] {
            assert!(is_marker(said), "{said:?}");
        }
        for said in [
            "",
            "\n",
            "NO_REPLY_TOKEN",
            "NO_REPLY NO_REPLY",
            "NO_REPLY needed",
            "Done.\nNO_REPLY",
            "no_reply",
            "NO_REPLY0123456789abcdefg",
        ] {
            assert!(!is_marker(said), "{said:?}");
        }
    }

    fn run(outcome: &str, bodies: &[Value]) -> Vec<Value> {
        let mut items = vec![
            json!({"itemId": "t", "observedAt": 1, "body": {"kind": "turn",
            "turnId": "t1", "state": "completed", "outcome": outcome, "completedAt": END}}),
        ];
        items.extend(bodies.iter().map(|body| {
            json!({"itemId": "i", "body": body, "observedAt": 2,
                "turnScope": {"kind": "turn", "turnItemId": "t"}})
        }));
        items
    }

    fn message(role: &str, text: &str) -> Value {
        json!({"kind": "message", "role": role, "blocks": [{"type": "text", "text": text}]})
    }

    fn call(name: &str) -> Value {
        json!({"kind": "tool-call", "name": name, "state": "completed"})
    }

    #[test]
    fn a_run_is_quiet_when_its_answer_is_only_the_marker() {
        let said = |text: &str| message("assistant", text);
        let boundary = json!({"kind": "status", "text": "orca · reply-boundary",
            "providerFrame": {"provider": "orca", "kind": "reply-boundary"}});
        for (bodies, quiet) in [
            (vec![said("NO_REPLY")], true),
            (vec![said("Looking."), call("Bash"), said("NO_REPLY")], true),
            (vec![said("Two are open."), said("NO_REPLY")], false),
            (
                vec![said("Two are open."), call("TaskStop"), said("NO_REPLY")],
                false,
            ),
            (
                vec![
                    said("Two are open."),
                    boundary,
                    call("Bash"),
                    said("NO_REPLY"),
                ],
                false,
            ),
            (vec![said("NO_REPLY"), message("user", "And now?")], false),
            (vec![call("Bash")], false),
        ] {
            assert_eq!(
                was_quiet(&run("success", &bodies), END),
                Some(quiet),
                "{bodies:?}"
            );
        }
    }

    /// The cases of `structured-agent-session-turn-reply.test.ts` at Orca 1.4.318.
    #[test]
    fn an_answer_before_ending_background_work_is_still_the_answer() {
        let tool = |name: &str, input: Value| json!({"kind": "tool-call", "name": name, "state": "completed", "input": input});
        let with = |mut call: Value, key: &str, value: Value| {
            call[key] = value;
            call
        };
        let kill = || tool("manage_task", json!({"Action": "kill", "TaskId": "a"}));
        let status = |task: &str| tool("Task status", json!({"action": "status", "task_id": task}));
        let list = || tool("List tasks", json!({"Action": "list"}));
        let stop = || tool("TaskStop", json!({"task_id": "a"}));
        let kill_all = || tool("manage_subagents", json!({"Action": "kill_all"}));
        for (calls, quiet) in [
            (vec![kill()], false),
            (
                vec![tool(
                    "Kill task b",
                    json!({"Action": "kill", "TaskId": "b"}),
                )],
                false,
            ),
            (
                vec![list(), status("a"), kill(), list(), status("a")],
                false,
            ),
            (
                vec![
                    kill_all(),
                    tool("List subagents", json!({"Action": "list"})),
                ],
                false,
            ),
            (
                vec![
                    tool("ToolSearch", json!({"query": "select:TaskStop"})),
                    stop(),
                ],
                false,
            ),
            (vec![tool("KillShell", json!({"shell_id": "s"}))], false),
            (vec![with(stop(), "state", "failed".into())], true),
            (vec![with(kill(), "exitCode", 1.into())], true),
            (
                vec![with(kill(), "mcpIdentity", json!({"server": "ext"}))],
                true,
            ),
            (vec![call("Edit"), kill()], true),
            (vec![list()], true),
            (vec![kill(), status("a"), status("b")], true),
            (vec![status("b"), kill()], true),
            (vec![kill_all(), status("a")], true),
            (
                vec![tool("ToolSearch", json!({"query": "select:TaskStop"}))],
                true,
            ),
        ] {
            let mut bodies = vec![message("assistant", "Two are open.")];
            bodies.extend(calls);
            bodies.push(message("assistant", "NO_REPLY"));
            assert_eq!(
                was_quiet(&run("success", &bodies), END),
                Some(quiet),
                "{bodies:?}"
            );
        }
    }

    #[test]
    fn a_question_asked_without_waiting_is_no_quiet_run() {
        let question = json!({"kind": "message", "role": "assistant", "blocks": [
            {"type": "tool-call", "name": "request_user_input_async", "input": {}}]});
        let bodies = [question, call("Bash"), message("assistant", "NO_REPLY")];

        assert_eq!(was_quiet(&run("success", &bodies), END), Some(false));
    }

    #[test]
    fn a_failed_run_is_not_quiet_and_a_run_not_held_is_unknown() {
        let quiet = [message("assistant", "NO_REPLY")];
        assert_eq!(was_quiet(&run("failure", &quiet), END), Some(false));
        assert_eq!(was_quiet(&run("success", &quiet), END + 1), None);
        assert_eq!(was_quiet(&run("success", &quiet)[1..], END), None);
    }

    #[test]
    fn a_sub_agents_words_are_not_the_bots() {
        let mut items = run("success", &[message("assistant", "NO_REPLY")]);
        let mut sub = run("success", &[message("assistant", "Found two.")]).remove(1);
        sub["agentId"] = "sub".into();
        items.push(sub);
        assert_eq!(was_quiet(&items, END), Some(true));
    }
}
