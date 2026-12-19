//! A recording of Paseo's own wire, played back request by request.
//! Recorded by `examples/paseo-record.rs`

use std::collections::{HashMap, VecDeque};

use serde_json::{Value, json};

/// What Paseo sent after one request: its replies, and the pushes up to the
/// next request on the same connection.
#[derive(Clone)]
struct Exchange {
    frames: Vec<Sent>,
}

#[derive(Clone)]
struct Sent {
    frame: Value,
    reply: bool,
}

/// Each request kind's exchanges, in the order the recording holds them.
pub struct Tape {
    header: Value,
    exchanges: HashMap<String, VecDeque<Exchange>>,
}

impl std::fmt::Debug for Tape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tape").finish_non_exhaustive()
    }
}

/// `hello`, `ping`, or the session message's own type.
pub fn kind(frame: &Value) -> Option<&str> {
    match frame["type"].as_str()? {
        "session" => frame.pointer("/message/type")?.as_str(),
        other => Some(other),
    }
}

fn request_id(frame: &Value) -> Option<&str> {
    frame.pointer("/message/requestId")?.as_str()
}

fn replied_to(frame: &Value) -> Option<&str> {
    frame.pointer("/message/payload/requestId")?.as_str()
}

impl Tape {
    /// # Panics
    /// On a line that is not JSON, or a recording with no header.
    #[expect(
        clippy::expect_used,
        reason = "a recording that does not parse has nothing to replay"
    )]
    pub fn parse(recording: &str) -> Self {
        let mut lines = recording.lines().filter(|line| !line.trim().is_empty());
        let header = serde_json::from_str(lines.next().expect("a header")).expect("json");
        let mut order: Vec<(String, Exchange)> = Vec::new();
        let mut latest: HashMap<u64, usize> = HashMap::new();
        let mut pending: HashMap<(u64, String), usize> = HashMap::new();
        for line in lines {
            let line: Value = serde_json::from_str(line).expect("a recording line");
            let conn = line["conn"].as_u64().unwrap_or_default();
            let frame = line["frame"].clone();
            if line["dir"] == "out" {
                let Some(kind) = kind(&frame).map(str::to_string) else {
                    continue;
                };
                order.push((kind, Exchange { frames: Vec::new() }));
                let at = order.len() - 1;
                latest.insert(conn, at);
                if let Some(id) = request_id(&frame) {
                    pending.insert((conn, id.to_string()), at);
                }
                continue;
            }
            let answered = replied_to(&frame).and_then(|id| pending.get(&(conn, id.to_string())));
            let (at, reply) = match answered {
                Some(at) => (*at, true),
                None => match latest.get(&conn) {
                    Some(at) => (*at, false),
                    None => continue,
                },
            };
            order[at].1.frames.push(Sent { frame, reply });
        }
        let mut exchanges: HashMap<String, VecDeque<Exchange>> = HashMap::new();
        for (kind, exchange) in order {
            exchanges.entry(kind).or_default().push_back(exchange);
        }
        Self { header, exchanges }
    }

    /// The recording's provenance line.
    pub fn header(&self) -> &Value {
        &self.header
    }

    /// What the recording sent after the next request of this one's kind, its
    /// replies addressed to this one. The last exchange of a kind repeats; a
    /// kind the recording never sent is refused.
    pub fn answer(&mut self, request: &Value) -> Vec<Value> {
        let Some(kind) = kind(request) else {
            return Vec::new();
        };
        let queue = self.exchanges.get_mut(kind);
        let exchange = match queue {
            Some(queue) if queue.len() > 1 => queue.pop_front(),
            Some(queue) => queue.front().cloned(),
            None => None,
        };
        let Some(exchange) = exchange else {
            return vec![
                json!({"type": "session", "message": {"type": "rpc_error", "payload": {
                    "requestId": request_id(request), "error": format!("the recording holds no {kind}"),
                }}}),
            ];
        };
        let live = request.pointer("/message/requestId").cloned();
        exchange
            .frames
            .into_iter()
            .map(|Sent { mut frame, reply }| {
                if reply && let Some(live) = &live {
                    frame["message"]["payload"]["requestId"] = live.clone();
                }
                frame
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECORDING: &str = r#"{"paseo":"0.0.0"}
{"conn":1,"dir":"out","frame":{"type":"hello"}}
{"conn":1,"dir":"in","frame":{"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}}
{"conn":1,"dir":"out","frame":{"type":"session","message":{"type":"fetch_agents_request","requestId":"uniji-1"}}}
{"conn":1,"dir":"out","frame":{"type":"session","message":{"type":"send_agent_message_request","requestId":"uniji-2"}}}
{"conn":1,"dir":"in","frame":{"type":"session","message":{"type":"fetch_agents_response","payload":{"requestId":"uniji-1","entries":[]}}}}
{"conn":1,"dir":"in","frame":{"type":"session","message":{"type":"agent_stream","payload":{"n":1}}}}
{"conn":2,"dir":"out","frame":{"type":"session","message":{"type":"fetch_agents_request","requestId":"uniji-1"}}}
{"conn":2,"dir":"in","frame":{"type":"session","message":{"type":"fetch_agents_response","payload":{"requestId":"uniji-1","entries":[1]}}}}
"#;

    fn request(kind: &str, id: &str) -> Value {
        json!({"type": "session", "message": {"type": kind, "requestId": id}})
    }

    #[test]
    fn a_reply_follows_its_request_and_a_push_the_latest_one() {
        let mut tape = Tape::parse(RECORDING);
        let hello = tape.answer(&json!({"type": "hello"}));
        assert_eq!(hello[0]["message"]["payload"]["status"], "server_info");
        let listed = tape.answer(&request("fetch_agents_request", "uniji-7"));
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0]["message"]["payload"]["requestId"], "uniji-7");
        let sent = tape.answer(&request("send_agent_message_request", "uniji-8"));
        assert_eq!(sent[0]["message"]["type"], "agent_stream");
    }

    #[test]
    fn the_last_exchange_of_a_kind_repeats() {
        let mut tape = Tape::parse(RECORDING);
        tape.answer(&request("fetch_agents_request", "uniji-1"));
        for id in ["uniji-2", "uniji-3"] {
            let listed = tape.answer(&request("fetch_agents_request", id));
            assert_eq!(listed[0]["message"]["payload"]["entries"], json!([1]));
            assert_eq!(listed[0]["message"]["payload"]["requestId"], id);
        }
    }

    #[test]
    fn an_unrecorded_kind_is_refused_under_its_id() {
        let mut tape = Tape::parse(RECORDING);
        let refused = tape.answer(&request("archive_agent_request", "uniji-4"));
        assert_eq!(refused[0]["message"]["type"], "rpc_error");
        assert_eq!(refused[0]["message"]["payload"]["requestId"], "uniji-4");
    }
}
