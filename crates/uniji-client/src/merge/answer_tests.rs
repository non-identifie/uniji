//! How a backend's reader answers what the server asks and takes what it answers, over
//! in-memory links.

use std::sync::atomic::AtomicBool;

use tokio::sync::mpsc;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::method::{PROMPT, RESUME, UNARCHIVE};
use uniji_protocol::session::CloseSessionRequest;

use super::tests::*;
use super::*;
use crate::link::{LineSink, Sending};

/// The server's end of an in-memory link that lists no session and keeps every reply the
/// client sends it.
#[derive(Debug)]
struct Replied {
    link: mpsc::UnboundedSender<Incoming>,
    replies: Arc<Mutex<Vec<Value>>>,
}

impl LineSink for Replied {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        match serde_json::from_str(line) {
            Ok(Envelope::Request { id, method, .. })
                if method == uniji_protocol::method::LIST_SESSIONS =>
            {
                let listed = Envelope::result(
                    id,
                    serde_json::to_value(ListSessionsResponse::new(Vec::new(), 1))
                        .expect("encodes"),
                );
                let _ = self.link.send(Incoming::Line(
                    serde_json::to_string(&listed).expect("encodes"),
                ));
            }
            Ok(Envelope::Response { .. }) => {
                let reply = serde_json::from_str(line).expect("json");
                self.replies.lock().expect("not poisoned").push(reply);
            }
            _ => {}
        }
        Box::pin(async { Ok(()) })
    }
}

/// `docs/protocol/permissions.md` § Asking every connection
#[tokio::test]
async fn a_withdrawn_question_is_answered_with_acps_dismissal() {
    let (sent, received) = mpsc::unbounded_channel();
    let replies = Arc::new(Mutex::new(Vec::new()));
    let connection = Connection {
        writer: DaemonWriter::new(Box::new(Replied {
            link: sent.clone(),
            replies: Arc::clone(&replies),
        })),
        lines: LineReader::new(Box::new(Scripted(received))),
        initialized: reporting(None).initialized.expect("it answered"),
    };
    let mut merge = Merge::new(vec![("desk".into(), connection)]);
    settle(&mut merge, |merge| merge.list() != ListState::Loading).await;

    for frame in [
        serde_json::json!({"jsonrpc": "2.0", "id": 9, "method": "session/request_permission",
                "params": {"sessionId": "a", "title": "Write", "options": []}}),
        serde_json::json!({"jsonrpc": "2.0", "id": 10, "method": "fs/read_text_file", "params": {}}),
        serde_json::json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 9}}),
    ] {
        let _ = sent.send(Incoming::Line(frame.to_string()));
    }
    let answered = || replies.lock().expect("not poisoned").len() == 2;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !answered() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both requests answered");
    let replies = replies.lock().expect("not poisoned").clone();
    assert_eq!(replies[0]["id"], 10);
    assert_eq!(replies[0]["error"]["code"], -32601);
    assert_eq!(
        replies[1],
        serde_json::json!({"jsonrpc": "2.0", "id": 9, "result": {"outcome": {"outcome": "cancelled"}}})
    );
}

/// The server's end of an in-memory link that lists session `a`, answers its resumes with
/// `resumed` in turn (the last one again once they run out), holding each resume's write for
/// `held`, its open with an empty transcript, and an unarchive and a prompt with nothing. Every
/// method it is sent is kept in `asked`.
#[derive(Debug)]
struct Serving {
    link: mpsc::UnboundedSender<Incoming>,
    resumed: Vec<ResponsePayload>,
    held: Duration,
    asked: Asked,
}

type Asked = Arc<Mutex<Vec<String>>>;

impl LineSink for Serving {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        let Ok(Envelope::Request { id, method, .. }) = serde_json::from_str(line) else {
            return Box::pin(async { Ok(()) });
        };
        self.asked
            .lock()
            .expect("not poisoned")
            .push(method.clone());
        let answer = match method.as_str() {
            UNARCHIVE | PROMPT => Envelope::result(id, serde_json::json!({})),
            uniji_protocol::method::LIST_SESSIONS => {
                let mut row = row("_sh.uniji/asleep");
                row.id = "a".to_string();
                Envelope::result(
                    id,
                    serde_json::to_value(ListSessionsResponse::new(vec![row], 1)).expect("encodes"),
                )
            }
            uniji_protocol::method::RESUME => {
                let payload = if self.resumed.len() > 1 {
                    self.resumed.remove(0)
                } else {
                    self.resumed[0].clone()
                };
                let answer = Envelope::Response {
                    id: Some(id),
                    payload,
                };
                let _ = self.link.send(Incoming::Line(
                    serde_json::to_string(&answer).expect("encodes"),
                ));
                let held = self.held;
                if held.is_zero() {
                    return Box::pin(async { Ok(()) });
                }
                return Box::pin(async move {
                    tokio::time::sleep(held).await;
                    Ok(())
                });
            }
            uniji_protocol::method::OPEN_SESSION => Envelope::result(
                id,
                serde_json::json!({"transcript": [], "seq": 0, "state": "_sh.uniji/asleep",
                        "pendingPermissions": [], "pendingElicitations": []}),
            ),
            _ => return Box::pin(async { Ok(()) }),
        };
        let _ = self.link.send(Incoming::Line(
            serde_json::to_string(&answer).expect("encodes"),
        ));
        Box::pin(async { Ok(()) })
    }
}

fn serving(
    resumed: Vec<ResponsePayload>,
    held: Duration,
) -> (Connection, mpsc::UnboundedSender<Incoming>) {
    serving_kept(resumed, held, Asked::default())
}

fn serving_kept(
    resumed: Vec<ResponsePayload>,
    held: Duration,
    asked: Asked,
) -> (Connection, mpsc::UnboundedSender<Incoming>) {
    let (sent, received) = mpsc::unbounded_channel();
    let connection = Connection {
        writer: DaemonWriter::new(Box::new(Serving {
            link: sent.clone(),
            resumed,
            held,
            asked,
        })),
        lines: LineReader::new(Box::new(Scripted(received))),
        initialized: reporting(None).initialized.expect("it answered"),
    };
    (connection, sent)
}

fn refusal() -> ResponsePayload {
    ResponsePayload::Error(RpcError::new(-32002, "no such session"))
}

fn archived() -> ResponsePayload {
    ResponsePayload::Error(RpcError::session_archived("session a is archived"))
}

fn resumed() -> ResponsePayload {
    ResponsePayload::Result(serde_json::json!({}))
}

async fn opened_once_settled(resumed: Vec<ResponsePayload>, held: Duration) -> Opened {
    let (connection, _link) = serving(resumed, held);
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;

    merge.open(Some(&key("local", "a")));
    settle(&mut merge, |merge| {
        !matches!(merge.opened(), Some((_, Opened::Loading)))
    })
    .await;
    tokio::time::sleep(held + AT_ONCE).await;
    merge.opened().expect("a session is open").1
}

/// An open whose resume was refused would show a snapshot that never moves again.
#[tokio::test]
async fn a_refused_resume_fails_the_open_session() {
    let Opened::Failed(reason) = opened_once_settled(vec![refusal()], Duration::ZERO).await else {
        panic!("the open fails");
    };
    assert!(reason.contains("refused to resume"), "{reason}");
}

#[tokio::test]
async fn a_resume_refused_before_the_open_is_asked_keeps_it_from_being_asked() {
    let Opened::Failed(reason) = opened_once_settled(vec![refusal()], AT_ONCE * 2).await else {
        panic!("the open stays failed");
    };
    assert!(reason.contains("refused to resume"), "{reason}");
}

/// `docs/protocol/session-setup.md` § Resuming a session
#[tokio::test]
async fn a_resume_refused_as_archived_reads_the_session_and_shows_it_archived() {
    let (connection, _link) = serving(vec![archived()], Duration::ZERO);
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;

    merge.open(Some(&key("local", "a")));
    let reads_archived = |merge: &Merge| {
        loaded(merge)
            .iter()
            .any(|row| row.info.archived == Some(true) && row.info.uniji.archived_at.is_some())
    };
    settle(&mut merge, |merge| {
        matches!(merge.opened(), Some((_, Opened::Loaded(_)))) && reads_archived(merge)
    })
    .await;
    tokio::time::sleep(AT_ONCE).await;

    assert!(
        matches!(merge.opened(), Some((_, Opened::Loaded(_)))),
        "the open stands; got {:?}",
        merge.opened()
    );
}

#[tokio::test]
async fn a_prompt_to_an_archived_session_unarchives_it_then_resumes_it() {
    let asked = Asked::default();
    let (connection, _link) = serving_kept(
        vec![archived(), resumed()],
        Duration::ZERO,
        Arc::clone(&asked),
    );
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;
    asked.lock().expect("not poisoned").clear();

    let prompt = serde_json::from_value(serde_json::json!({"sessionId": "a", "prompt": []}))
        .expect("a prompt");
    merge
        .request(&"local".into(), ClientRequest::Prompt(prompt))
        .await
        .expect("the prompt is taken");

    assert_eq!(
        *asked.lock().expect("not poisoned"),
        [RESUME, UNARCHIVE, RESUME, PROMPT]
    );
}

/// A resume asked by a request, not by the open, says nothing of the open's subscription.
#[tokio::test]
async fn a_refused_resume_the_open_did_not_ask_leaves_it_open() {
    let (connection, _link) = serving(vec![resumed(), refusal()], Duration::ZERO);
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;
    merge.open(Some(&key("local", "a")));
    settle(&mut merge, |merge| {
        matches!(merge.opened(), Some((_, Opened::Loaded(_))))
    })
    .await;

    merge
        .request(
            &"local".into(),
            ClientRequest::Resume(ResumeSessionRequest::of("a")),
        )
        .await
        .expect_err("the server refuses the second resume");
    tokio::time::sleep(AT_ONCE).await;

    assert!(
        matches!(merge.opened(), Some((_, Opened::Loaded(_)))),
        "the open stands; got {:?}",
        merge.opened()
    );
}

/// An answer read on a lost link says nothing of the sessions active on the next one,
/// however late its request is polled.
#[tokio::test]
async fn an_answer_from_a_lost_link_settles_nothing_on_the_next() {
    let (first, cut) = serving(vec![resumed()], Duration::ZERO);
    let (second, _second_link) = serving(vec![resumed()], Duration::ZERO);
    let second = Mutex::new(Some(second));
    let redial: Redial = Box::new(move || {
        let next = second.lock().expect("not poisoned").take();
        Box::pin(async move { next.ok_or_else(|| anyhow!("dialled once")) })
    });
    let mut merge = Merge::reaching(vec![(
        "local".into(),
        Reach::Redialled {
            connected: Some(Box::new(first)),
            redial,
        },
    )]);
    settle(&mut merge, is_loaded).await;

    let mut resumed = std::pin::pin!(merge.request(
        &"local".into(),
        ClientRequest::Resume(ResumeSessionRequest::of("a")),
    ));
    let first_poll =
        std::future::poll_fn(|cx| std::task::Poll::Ready(resumed.as_mut().poll(cx))).await;
    assert!(first_poll.is_pending(), "the resume is sent and waits");
    let holds = |merge: &Merge| merge.lock()[0].active.holds("a");
    tokio::time::timeout(SETTLE, async {
        while !holds(&merge) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the reader settles the resume as it takes the answer");

    let _ = cut.send(Incoming::Closed { reason: None });
    settle(&mut merge, |merge| {
        merge.link(&"local".into()) == Some(LinkState::Live) && !holds(merge)
    })
    .await;
    resumed.await.expect("the first link answered");
    assert!(!holds(&merge), "the new link resumed nothing");
}

/// The server's end of an in-memory link that lists no session and refuses every reply, and
/// marks `closed` once the client lets go of it.
#[derive(Debug)]
struct Unwritable {
    link: mpsc::UnboundedSender<Incoming>,
    closed: Arc<AtomicBool>,
}

impl Drop for Unwritable {
    fn drop(&mut self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

impl LineSink for Unwritable {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        match serde_json::from_str(line) {
            Ok(Envelope::Request { id, .. }) => {
                let listed = Envelope::result(
                    id,
                    serde_json::to_value(ListSessionsResponse::new(Vec::new(), 1))
                        .expect("encodes"),
                );
                let _ = self.link.send(Incoming::Line(
                    serde_json::to_string(&listed).expect("encodes"),
                ));
                Box::pin(async { Ok(()) })
            }
            _ => Box::pin(async { Err(std::io::Error::other("the socket is broken")) }),
        }
    }
}

#[tokio::test]
async fn a_reply_that_cannot_be_written_ends_the_link() {
    let (sent, received) = mpsc::unbounded_channel();
    let closed = Arc::new(AtomicBool::new(false));
    let connection = Connection {
        writer: DaemonWriter::new(Box::new(Unwritable {
            link: sent.clone(),
            closed: Arc::clone(&closed),
        })),
        lines: LineReader::new(Box::new(Scripted(received))),
        initialized: reporting(None).initialized.expect("it answered"),
    };
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;

    let asked = serde_json::json!({"jsonrpc": "2.0", "id": 10,
            "method": "fs/read_text_file", "params": {}});
    let _ = sent.send(Incoming::Line(asked.to_string()));
    settle(&mut merge, |merge| down_ids(merge) == vec!["local".into()]).await;
    let Some(LinkState::Down {
        reason: Some(reason),
    }) = merge.link(&"local".into())
    else {
        panic!("the link is down with a reason");
    };
    assert!(reason.contains("the socket is broken"), "{reason}");
    assert!(
        closed.load(std::sync::atomic::Ordering::Relaxed),
        "the server sees the connection close"
    );
}

fn set_option(session: &str) -> ClientRequest {
    ClientRequest::SetConfigOption(
        serde_json::from_value(serde_json::json!({
            "sessionId": session, "configId": "mode", "type": "id", "value": "plan",
        }))
        .expect("decodes"),
    )
}

fn entries(merge: &Merge) -> [usize; 3] {
    let held = &merge.lock()[0];
    [
        held.waiting.len(),
        held.option_sets.len(),
        held.settles.len(),
    ]
}

#[tokio::test]
async fn a_dropped_request_leaves_nothing_waiting() {
    let (connection, _link) = serving(vec![resumed()], Duration::ZERO);
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;
    let local = BackendId::from("local");
    let written = |request| tokio::time::timeout(SETTLE, merge.send(&local, request));
    let idle = entries(&merge);

    let set = written(set_option("a"))
        .await
        .expect("written in time")
        .expect("written");
    let close = ClientRequest::Close(CloseSessionRequest::new("a"));
    let closing = written(close)
        .await
        .expect("written in time")
        .expect("written");
    assert_ne!(entries(&merge), idle, "both requests wait");

    drop(set);
    drop(closing);
    assert_eq!(entries(&merge), idle);
}

/// Each link's ids start at 1, so a lost link's request shares its id with one on the next.
#[tokio::test]
async fn a_request_dropped_after_its_link_was_lost_leaves_the_next_links_request() {
    let (first, cut) = serving(vec![resumed()], Duration::ZERO);
    let (second, _second_link) = serving(vec![resumed()], Duration::ZERO);
    let second = Mutex::new(Some(second));
    let redial: Redial = Box::new(move || {
        let next = second.lock().expect("not poisoned").take();
        Box::pin(async move { next.ok_or_else(|| anyhow!("dialled once")) })
    });
    let reach = Reach::Redialled {
        connected: Some(Box::new(first)),
        redial,
    };
    let mut merge = Merge::reaching(vec![("local".into(), reach)]);
    settle(&mut merge, is_loaded).await;
    let local = BackendId::from("local");
    let close = || ClientRequest::Close(CloseSessionRequest::new("a"));
    let ids = |merge: &Merge| merge.lock()[0].waiting.keys().cloned().collect::<Vec<_>>();

    let lost = merge.send(&local, close()).await.expect("written");
    let lost_ids = ids(&merge);
    let _ = cut.send(Incoming::Closed { reason: None });
    settle(&mut merge, |merge| {
        merge.link(&"local".into()) == Some(LinkState::Live) && ids(merge).is_empty()
    })
    .await;
    settle(&mut merge, |merge| !merge.is_rereading(&"local".into())).await;
    let kept = merge.send(&local, close()).await.expect("written");
    assert_eq!(ids(&merge), lost_ids, "the two requests share an id");

    drop(lost);
    assert_eq!(ids(&merge), lost_ids);
    drop(kept);
    assert_eq!(ids(&merge), []);
}

/// Whether the server closed the session is unknown, so the next request resumes it again.
#[tokio::test]
async fn a_dropped_close_leaves_its_session_to_be_resumed_again() {
    let (connection, _link) = serving(vec![resumed()], Duration::ZERO);
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(&mut merge, is_loaded).await;
    let resume = ClientRequest::Resume(ResumeSessionRequest::of("a"));
    merge
        .request(&"local".into(), resume)
        .await
        .expect("resumes");
    assert!(merge.lock()[0].active.holds("a"));

    let close = ClientRequest::Close(CloseSessionRequest::new("a"));
    drop(merge.send(&"local".into(), close).await.expect("written"));

    assert!(!merge.lock()[0].active.holds("a"));
}
