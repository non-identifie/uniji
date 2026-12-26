//! A chat channel's state as the ACP updates the shared fold records.

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v1::schema::{
    ContentBlock, ContentChunk, Diff, MessageId, ResourceLink, SessionUpdate, Terminal, ToolCall,
    ToolCallContent, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
};
use ahp_types::StringOrMarkdown;
use std::collections::HashMap;

use ahp_types::state::{
    ChatInputAnswer, ChatInputRequest, ChatInputResponseKind, ChatState, ConfirmationOption,
    ConfirmationOptionKind, ContentRef, MessageAttachment, ResponsePart, TerminalCommandResult,
    ToolCallCancellationReason, ToolCallState, ToolInput, ToolResultContent,
    ToolResultFileEditContent, ToolResultTerminalContent, TurnState,
};
use uniji_protocol::elicitation::{CreateElicitationResponse, ElicitationRequestedNotification};
use uniji_protocol::entry::{EntryBody, EntryId, v2};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::prompt::STOP_CANCELLED;
use uniji_protocol::time::millis;
use uniji_server::fold::{self, TurnState as FoldTurn};
use uniji_server::{elicitation, permission, question_id};

use crate::files;
use crate::links::Linker;
use crate::list;
use crate::question::{self, Question};
use crate::reader::{NoContent, Reader};
use uniji_server::file_links::DEADLINE;
use uniji_server::sink::TranscriptSink;
use uniji_server::transcript::{END_TURN, Origin, Sink, end_turn, fail_turn};
use uniji_server::upload::{MAX_UPLOAD, decoded_size, extension_for};

/// One thing a chat's state said since it was last read.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Translated {
    /// A person's message, keyed by the turn or steering message it came with.
    User {
        key: String,
        text: String,
        attachments: Vec<MessageAttachment>,
        /// When the host started the turn, in epoch milliseconds, when it says.
        at: Option<u64>,
    },
    Update(Box<SessionUpdate>),
    /// A call whose content waits on what the host holds by reference: `update` carries none.
    Call {
        chat: String,
        update: Box<SessionUpdate>,
        content: Vec<Block>,
    },
    /// An agent message the host holds by reference, which `chat` publishes.
    Referenced {
        message: String,
        chat: String,
        uri: String,
        /// Once a read failed: the entry holding its place, and the reads so far.
        failed: Option<(EntryId, u8)>,
    },
    /// The input a held call was given: the shared fold's patch carries no raw input.
    /// `None` clears input the call no longer holds inline.
    Input {
        tool_call_id: String,
        input: Option<serde_json::Value>,
    },
    /// The input a held call was given by reference, which `chat` publishes.
    InputRef {
        chat: String,
        tool_call_id: String,
        uri: String,
    },
    /// A call cancelled mid-run, settled outside the fold: ACP 1.x has no cancelled status.
    Cancelled(String),
    /// A terminal a call names, said ahead of the call; `result` once its command exited.
    Terminal {
        terminal_id: String,
        result: Option<TerminalCommandResult>,
    },
    /// A call waiting on the person's confirmation.
    Asked(Ask),
    /// An ask settled by whoever answered it; `option` is the option picked, when known.
    Resolved {
        permission_id: String,
        option: Option<String>,
        /// Whether the host approved the call, when it settled it rather than cancelling it.
        approved: Option<bool>,
    },
    /// A question the agent asks through an input request.
    Questioned {
        chat: String,
        request: Box<ChatInputRequest>,
    },
    /// An input request completed, by whoever answered it.
    Answered {
        request_id: String,
        response: Option<ChatInputResponseKind>,
        answers: Option<HashMap<String, ChatInputAnswer>>,
    },
    /// A turn's end, `at` when the host's start and duration say it.
    TurnEnd {
        stop_reason: String,
        at: Option<u64>,
    },
    Failed {
        message: String,
        at: Option<u64>,
    },
}

/// A call's result content, before the reads and uploads it needs are done.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Block {
    Ready(ToolCallContent),
    /// An edit whose sides the host holds by reference.
    Edit(ToolResultFileEditContent),
    /// Bytes the result carries inline, as base64.
    Embedded {
        data: String,
        content_type: String,
    },
}

/// What a confirmation needs answering with, and where the answer goes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Ask {
    pub permission_id: String,
    pub turn_id: String,
    pub tool_call_id: String,
    pub title: String,
    pub options: Vec<ConfirmationOption>,
    /// The option answered from here, which a host may record without naming it.
    pub answered: Option<String>,
    /// Whether it confirms the call's result, answered with `chat/toolCallResultConfirmed`.
    pub result: bool,
}

/// What a chat's state has already said, so the next state says only what is new.
#[derive(Debug, Default)]
pub(crate) struct Said {
    turns: Vec<TurnSaid>,
    steering: Vec<String>,
    /// What a failed read left to apply again, the next time the chat's state is read.
    unread: Vec<Translated>,
}

impl Said {
    pub(crate) fn read_again(&mut self, item: Translated) {
        self.unread.push(item);
    }
}

#[derive(Debug)]
struct TurnSaid {
    id: String,
    parts: Vec<PartSaid>,
    ended: bool,
}

#[derive(Debug, PartialEq)]
enum PartSaid {
    Text {
        id: String,
        len: usize,
    },
    Thought {
        id: String,
        len: usize,
    },
    Call {
        id: String,
        input: Option<serde_json::Value>,
        input_ref: Option<Box<(String, Option<String>)>>,
        status: ToolCallStatus,
        cancelled: bool,
        asking: Option<Vec<ConfirmationOption>>,
        result: bool,
        title: String,
        content: Option<Vec<Block>>,
        /// Each terminal's result, which the call's content does not carry.
        terminals: Vec<Option<TerminalCommandResult>>,
    },
    Input {
        id: String,
        resolved: bool,
    },
    /// A part said once, whole: a notification, or a message held by reference.
    Whole,
    Other,
}

/// What `chat` says that `said` has not, where `steered` names the steer each turn was started
/// from: a steer already said in the turn it was sent to is not said again as the next turn's.
pub(crate) fn translate(
    said: &mut Said,
    chat: &ChatState,
    steered: &std::collections::HashMap<String, String>,
) -> Vec<Translated> {
    let ended = chat.turns.iter().map(|turn| {
        let opened = turn.started_at.as_deref().and_then(millis);
        (
            turn.id.as_str(),
            &turn.message,
            turn.response_parts.as_slice(),
            Some(&turn.state),
            (opened, closed(opened, turn.duration)),
        )
    });
    let active = chat.active_turn.iter().map(|turn| {
        (
            turn.id.as_str(),
            &turn.message,
            turn.response_parts.as_slice(),
            None,
            (millis(&turn.started_at), None),
        )
    });
    let mut out = std::mem::take(&mut said.unread);
    for (id, message, parts, state, (opened, closed)) in ended.chain(active) {
        let at = if let Some(at) = said.turns.iter().position(|turn| turn.id == id) {
            at
        } else {
            said.turns.push(TurnSaid {
                id: id.to_string(),
                parts: Vec::new(),
                ended: false,
            });
            let said_as_steer = steered
                .get(id)
                .is_some_and(|steer| said.steering.contains(steer));
            if !said_as_steer {
                out.push(Translated::User {
                    key: id.to_string(),
                    text: message.text.clone(),
                    attachments: message.attachments.clone().unwrap_or_default(),
                    at: opened,
                });
            }
            said.turns.len() - 1
        };
        let turn = &mut said.turns[at];
        if turn.ended {
            continue;
        }
        for (index, part) in parts.iter().enumerate() {
            let held = turn.parts.get(index);
            let (now, items) = say(held, part, &chat.resource, (id, index));
            out.extend(items);
            if index < turn.parts.len() {
                turn.parts[index] = now;
            } else {
                turn.parts.push(now);
            }
        }
        if state.is_none()
            && let Some(steering) = &chat.steering_message
            && !said.steering.contains(&steering.id)
        {
            said.steering.push(steering.id.clone());
            out.push(Translated::User {
                key: steering.id.clone(),
                text: steering.message.text.clone(),
                attachments: steering.message.attachments.clone().unwrap_or_default(),
                at: None,
            });
        }
        let turn = &mut said.turns[at];
        if let Some(state) = state {
            turn.ended = true;
            out.push(match state {
                TurnState::Complete => Translated::TurnEnd {
                    stop_reason: END_TURN.to_string(),
                    at: closed,
                },
                TurnState::Cancelled => Translated::TurnEnd {
                    stop_reason: STOP_CANCELLED.to_string(),
                    at: closed,
                },
                TurnState::Error => Translated::Failed {
                    message: failure(parts),
                    at: closed,
                },
            });
        }
    }
    out
}

fn closed(opened: Option<u64>, duration: Option<i64>) -> Option<u64> {
    opened?.checked_add(u64::try_from(duration?).ok()?)
}

fn failure(parts: &[ResponsePart]) -> String {
    parts
        .iter()
        .rev()
        .find_map(|part| match part {
            ResponsePart::Error(error) => Some(error.error.message.clone()),
            _ => None,
        })
        .unwrap_or_else(|| "the turn failed".to_string())
}

fn say(
    held: Option<&PartSaid>,
    part: &ResponsePart,
    chat: &str,
    (turn_id, index): (&str, usize),
) -> (PartSaid, Vec<Translated>) {
    match part {
        ResponsePart::Markdown(text) => {
            let from = match held {
                Some(PartSaid::Text { id, len }) if *id == text.id => *len,
                _ => 0,
            };
            let now = PartSaid::Text {
                id: text.id.clone(),
                len: text.content.len(),
            };
            (
                now,
                suffix(&text.content, from)
                    .map(|said| Translated::Update(Box::new(chunk(&text.id, said, false))))
                    .into_iter()
                    .collect(),
            )
        }
        ResponsePart::Reasoning(thought) => {
            let from = match held {
                Some(PartSaid::Thought { id, len }) if *id == thought.id => *len,
                _ => 0,
            };
            let now = PartSaid::Thought {
                id: thought.id.clone(),
                len: thought.content.len(),
            };
            (
                now,
                suffix(&thought.content, from)
                    .map(|said| Translated::Update(Box::new(chunk(&thought.id, said, true))))
                    .into_iter()
                    .collect(),
            )
        }
        ResponsePart::ToolCall(call) => call_said(held, &call.tool_call, chat, turn_id),
        ResponsePart::InputRequest(part) => {
            let id = part.request.id.clone();
            let resolved = part.response.is_some();
            let was = match held {
                Some(PartSaid::Input { id: held, resolved }) if *held == id => Some(*resolved),
                _ => None,
            };
            let mut out = Vec::new();
            if was.is_none() {
                out.push(Translated::Questioned {
                    chat: chat.to_string(),
                    request: Box::new(part.request.clone()),
                });
            }
            if resolved && was != Some(true) {
                out.push(Translated::Answered {
                    request_id: id.clone(),
                    response: part.response,
                    answers: part.request.answers.clone(),
                });
            }
            (PartSaid::Input { id, resolved }, out)
        }
        ResponsePart::SystemNotification(notice) => {
            let said = match held {
                Some(PartSaid::Whole) => Vec::new(),
                _ => vec![Translated::Update(Box::new(chunk(
                    &format!("{turn_id}#{index}"),
                    &format!("\n\n{}\n\n", text(&notice.content)),
                    false,
                )))],
            };
            (PartSaid::Whole, said)
        }
        ResponsePart::ContentRef(part) => {
            let said = match held {
                Some(PartSaid::Whole) => Vec::new(),
                _ => vec![Translated::Referenced {
                    message: format!("{turn_id}#{index}"),
                    chat: chat.to_string(),
                    uri: part.uri.clone(),
                    failed: None,
                }],
            };
            (PartSaid::Whole, said)
        }
        _ => (PartSaid::Other, Vec::new()),
    }
}

/// The text past `from`, when the held text is still its prefix and there is more of it.
fn suffix(content: &str, from: usize) -> Option<&str> {
    content.get(from..).filter(|rest| !rest.is_empty())
}

fn chunk(message_id: &str, text: &str, thought: bool) -> SessionUpdate {
    let chunk = ContentChunk::new(text.to_string().into())
        .message_id(MessageId::new(message_id.to_string()));
    if thought {
        SessionUpdate::AgentThoughtChunk(chunk)
    } else {
        SessionUpdate::AgentMessageChunk(chunk)
    }
}

struct CallReading<'a> {
    id: &'a str,
    name: &'a str,
    title: String,
    /// The input the call was given, once whole: streamed partial input is not the payload.
    input: Option<serde_json::Value>,
    /// The input held by reference, read once the call is said.
    input_ref: Option<ContentRef>,
    status: ToolCallStatus,
    content: Option<Vec<Block>>,
    terminals: Vec<&'a ToolResultTerminalContent>,
    cancelled: bool,
    /// Cancelled as the person's denial, not skipped with its turn.
    denied: bool,
    asking: Option<Vec<ConfirmationOption>>,
    /// Whether what it asks to confirm is its result rather than its run.
    result: bool,
    selected: Option<&'a ConfirmationOption>,
}

impl<'a> CallReading<'a> {
    fn new(id: &'a str, name: &'a str, title: String, status: ToolCallStatus) -> Self {
        Self {
            id,
            name,
            title,
            input: None,
            input_ref: None,
            status,
            content: None,
            terminals: Vec::new(),
            cancelled: false,
            denied: false,
            asking: None,
            result: false,
            selected: None,
        }
    }
}

fn read_call(state: &ToolCallState) -> Option<CallReading<'_>> {
    Some(match state {
        ToolCallState::Streaming(call) => CallReading::new(
            &call.tool_call_id,
            &call.tool_name,
            call.invocation_message
                .as_ref()
                .map_or_else(|| call.display_name.clone(), text),
            ToolCallStatus::Pending,
        ),
        ToolCallState::PendingConfirmation(call) => CallReading {
            input: input(call.tool_input.as_ref()),
            input_ref: input_ref(call.tool_input.as_ref()),
            asking: Some(
                call.options
                    .clone()
                    .filter(|options| !options.is_empty())
                    .unwrap_or_else(approve_or_deny),
            ),
            ..CallReading::new(
                &call.tool_call_id,
                &call.tool_name,
                text(&call.invocation_message),
                ToolCallStatus::Pending,
            )
        },
        ToolCallState::Running(call) => CallReading {
            input: input(call.tool_input.as_ref()),
            input_ref: input_ref(call.tool_input.as_ref()),
            content: results(call.content.as_deref()),
            terminals: terminals(call.content.as_deref()),
            selected: call.selected_option.as_ref(),
            ..CallReading::new(
                &call.tool_call_id,
                &call.tool_name,
                text(&call.invocation_message),
                ToolCallStatus::InProgress,
            )
        },
        ToolCallState::AuthRequired(call) => CallReading {
            input: input(call.tool_input.as_ref()),
            input_ref: input_ref(call.tool_input.as_ref()),
            ..CallReading::new(
                &call.tool_call_id,
                &call.tool_name,
                call.display_name.clone(),
                ToolCallStatus::Pending,
            )
        },
        ToolCallState::PendingResultConfirmation(call) => CallReading {
            input: input(call.tool_input.as_ref()),
            input_ref: input_ref(call.tool_input.as_ref()),
            content: settled(call.content.as_deref(), call.success, call.error.as_ref()),
            terminals: terminals(call.content.as_deref()),
            asking: Some(approve_or_deny()),
            result: true,
            ..CallReading::new(
                &call.tool_call_id,
                &call.tool_name,
                text(&call.invocation_message),
                ToolCallStatus::InProgress,
            )
        },
        ToolCallState::Completed(call) => CallReading {
            input: input(call.tool_input.as_ref()),
            input_ref: input_ref(call.tool_input.as_ref()),
            content: settled(call.content.as_deref(), call.success, call.error.as_ref()),
            terminals: terminals(call.content.as_deref()),
            selected: call.selected_option.as_ref(),
            ..CallReading::new(
                &call.tool_call_id,
                &call.tool_name,
                text(&call.past_tense_message),
                if call.success {
                    ToolCallStatus::Completed
                } else {
                    ToolCallStatus::Failed
                },
            )
        },
        ToolCallState::Cancelled(call) => CallReading {
            input: input(call.tool_input.as_ref()),
            input_ref: input_ref(call.tool_input.as_ref()),
            cancelled: true,
            denied: call.reason == ToolCallCancellationReason::Denied,
            selected: call.selected_option.as_ref(),
            ..CallReading::new(
                &call.tool_call_id,
                &call.tool_name,
                text(&call.invocation_message),
                ToolCallStatus::Failed,
            )
        },
        ToolCallState::Unknown(_) => return None,
    })
}

fn call_said(
    held: Option<&PartSaid>,
    state: &ToolCallState,
    chat: &str,
    turn_id: &str,
) -> (PartSaid, Vec<Translated>) {
    let Some(call) = read_call(state) else {
        return (PartSaid::Other, Vec::new());
    };
    let was_asking = match held {
        Some(PartSaid::Call {
            id, asking, result, ..
        }) if id == call.id => asking.as_ref().map(|_| *result),
        _ => None,
    };
    let asked = |result: bool| {
        if result {
            format!("{chat}#{}#result", call.id)
        } else {
            format!("{chat}#{}", call.id)
        }
    };
    let now_asking = call.asking.as_ref().map(|_| call.result);
    let changed = was_asking != now_asking;
    let ask = changed
        .then(|| call.asking.clone())
        .flatten()
        .map(|options| Ask {
            permission_id: asked(call.result),
            turn_id: turn_id.to_string(),
            tool_call_id: call.id.to_string(),
            title: call.title.clone(),
            options,
            answered: None,
            result: call.result,
        });
    let resolved = changed
        .then_some(was_asking)
        .flatten()
        .map(|result| Translated::Resolved {
            permission_id: asked(result),
            option: call.selected.map(|option| option.id.clone()),
            approved: match (call.cancelled, call.denied) {
                (false, _) => Some(true),
                (true, true) => Some(false),
                (true, false) => None,
            },
        });
    let input_changed = match held {
        Some(PartSaid::Call { id, input, .. }) if id == call.id => *input != call.input,
        _ => call.input.is_some(),
    };
    let ref_changed = match held {
        Some(PartSaid::Call { id, input_ref, .. }) if id == call.id => {
            *input_ref != reference_key(call.input_ref.as_ref())
        }
        _ => call.input_ref.is_some(),
    };
    let now = PartSaid::Call {
        id: call.id.to_string(),
        input: call.input.clone(),
        input_ref: reference_key(call.input_ref.as_ref()),
        status: call.status,
        cancelled: call.cancelled,
        asking: call.asking.clone(),
        result: call.result,
        title: call.title.clone(),
        content: call.content.clone(),
        terminals: call
            .terminals
            .iter()
            .map(|terminal| terminal.result.clone())
            .collect(),
    };
    let said = said_call(held, &now, &call, chat);
    let mut out: Vec<Translated> = said
        .is_some()
        .then(|| {
            call.terminals.iter().map(|terminal| Translated::Terminal {
                terminal_id: terminal.resource.clone(),
                result: terminal.result.clone(),
            })
        })
        .into_iter()
        .flatten()
        .collect();
    out.extend(said);
    if input_changed {
        out.push(Translated::Input {
            tool_call_id: call.id.to_string(),
            input: call.input,
        });
    }
    if ref_changed && let Some(reference) = &call.input_ref {
        out.push(Translated::InputRef {
            chat: chat.to_string(),
            tool_call_id: call.id.to_string(),
            uri: reference.uri.clone(),
        });
    }
    out.extend(ask.map(Translated::Asked));
    out.extend(resolved);
    if call.cancelled {
        out.push(Translated::Cancelled(call.id.to_string()));
    }
    (now, out)
}

/// What `call` says that `held` did not: nothing, a patch of the same call, or a new call.
fn said_call(
    held: Option<&PartSaid>,
    now: &PartSaid,
    call: &CallReading<'_>,
    chat: &str,
) -> Option<Translated> {
    let update = match held {
        Some(PartSaid::Call { id, .. }) if id == call.id && held == Some(now) => return None,
        Some(PartSaid::Call {
            id,
            content: had_content,
            ..
        }) if id == call.id => {
            let mut fields = ToolCallUpdateFields::new()
                .name(call.name.to_string())
                .status(call.status)
                .title(call.title.clone());
            if call.content.is_none() && had_content.is_some() {
                fields = fields.content(Vec::new());
            }
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(call.id.to_string(), fields))
        }
        _ => SessionUpdate::ToolCall(
            ToolCall::new(call.id.to_string(), call.title.clone())
                .name(call.name.to_string())
                .status(call.status),
        ),
    };
    let update = Box::new(update);
    let unchanged = matches!(
        held,
        Some(PartSaid::Call { id, content, .. }) if id == call.id && *content == call.content
    );
    Some(match &call.content {
        Some(content) if !unchanged => Translated::Call {
            chat: chat.to_string(),
            update,
            content: content.clone(),
        },
        _ => Translated::Update(update),
    })
}

/// The options a host that named none is taken to offer.
fn approve_or_deny() -> Vec<ConfirmationOption> {
    [
        ("approve", "Allow", ConfirmationOptionKind::Approve),
        ("deny", "Deny", ConfirmationOptionKind::Deny),
    ]
    .into_iter()
    .map(|(id, label, kind)| ConfirmationOption {
        id: id.to_string(),
        label: label.to_string(),
        kind,
        group: None,
    })
    .collect()
}

/// The option an answer naming none picked: the one answered from here if it agrees with the
/// host's verdict, else the only option of that kind.
fn read_option(ask: &Ask, approved: bool) -> Option<String> {
    let wanted = if approved {
        ConfirmationOptionKind::Approve
    } else {
        ConfirmationOptionKind::Deny
    };
    let mut fitting = ask.options.iter().filter(|option| option.kind == wanted);
    if let Some(answered) = &ask.answered
        && fitting.clone().any(|option| &option.id == answered)
    {
        return Some(answered.clone());
    }
    match (fitting.next(), fitting.next()) {
        (Some(only), None) => Some(only.id.clone()),
        _ => None,
    }
}

fn text(said: &StringOrMarkdown) -> String {
    match said {
        StringOrMarkdown::Plain(text) => text.clone(),
        StringOrMarkdown::Markdown { markdown, .. } => unlinked(markdown),
    }
}

/// Markdown as plain text: a link reads as its text, or as the file an empty one names, and
/// a code span keeps its backticks.
fn unlinked(markdown: &str) -> String {
    use pulldown_cmark::{Event, Parser, Tag, TagEnd};
    let mut out = String::with_capacity(markdown.len());
    let mut links: Vec<(usize, String)> = Vec::new();
    for event in Parser::new(markdown) {
        match event {
            Event::Text(text) | Event::Html(text) | Event::InlineHtml(text) => out.push_str(&text),
            Event::Code(code) => {
                out.push('`');
                out.push_str(&code);
                out.push('`');
            }
            Event::Start(Tag::Link { dest_url, .. } | Tag::Image { dest_url, .. }) => {
                links.push((out.len(), dest_url.into_string()));
            }
            Event::End(TagEnd::Link | TagEnd::Image) => {
                if let Some((from, target)) = links.pop()
                    && out.len() == from
                {
                    out.push_str(&linked_name(&target));
                }
            }
            Event::SoftBreak
            | Event::HardBreak
            | Event::End(TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::Item) => out.push(' '),
            _ => {}
        }
    }
    out.trim_end().to_string()
}

/// The file name a link target names, else the target as written.
fn linked_name(target: &str) -> String {
    let bare = target.split(['#', '?']).next().unwrap_or(target);
    crate::list::path(bare)
        .and_then(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| target.to_string())
}

/// The name a link to `uri` is shown by: its file, or its last path segment.
fn resource_name(uri: &str) -> String {
    if uri.starts_with("file://") {
        return linked_name(uri);
    }
    let bare = uri.split(['#', '?']).next().unwrap_or(uri);
    bare.trim_end_matches('/')
        .rsplit('/')
        .next()
        .filter(|segment| !segment.is_empty() && !segment.ends_with(':'))
        .unwrap_or(uri)
        .to_string()
}

/// The input a call was given, when the host holds it inline.
fn input(input: Option<&ToolInput>) -> Option<serde_json::Value> {
    match input? {
        ToolInput::Inline(inline) => Some(parsed(inline)),
        ToolInput::ContentRef(_) => None,
    }
}

fn input_ref(input: Option<&ToolInput>) -> Option<ContentRef> {
    match input? {
        ToolInput::ContentRef(reference) => Some(reference.clone()),
        ToolInput::Inline(_) => None,
    }
}

/// What names a version of the content a reference points at.
fn reference_key(reference: Option<&ContentRef>) -> Option<Box<(String, Option<String>)>> {
    reference.map(|reference| Box::new((reference.uri.clone(), reference.nonce.clone())))
}

fn parsed(input: &str) -> serde_json::Value {
    serde_json::from_str(input).unwrap_or_else(|_| serde_json::Value::String(input.to_string()))
}

/// A settled call's content, a failed one's error text added when its content does not hold it.
fn settled(
    content: Option<&[ToolResultContent]>,
    success: bool,
    error: Option<&serde_json::Value>,
) -> Option<Vec<Block>> {
    let mut said = results(content);
    let Some(error) = error.filter(|_| !success).and_then(error_text) else {
        return said;
    };
    let block = Block::Ready(ToolCallContent::from(error));
    let blocks = said.get_or_insert_with(Vec::new);
    if !blocks.contains(&block) {
        blocks.push(block);
    }
    said
}

/// AHP leaves an error's shape open: a string, an object with a `message`, or anything else as
/// JSON.
fn error_text(error: &serde_json::Value) -> Option<String> {
    let text = match error {
        serde_json::Value::Null => return None,
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Object(error) => match error.get("message") {
            Some(serde_json::Value::String(message)) => message.clone(),
            _ => serde_json::to_string(error).ok()?,
        },
        other => other.to_string(),
    };
    (!text.trim().is_empty()).then_some(text)
}

fn results(content: Option<&[ToolResultContent]>) -> Option<Vec<Block>> {
    let said: Vec<Block> = content?
        .iter()
        .filter_map(|item| match item {
            ToolResultContent::Text(text) => {
                Some(Block::Ready(ToolCallContent::from(text.text.clone())))
            }
            ToolResultContent::Terminal(terminal) => Some(Block::Ready(ToolCallContent::Terminal(
                Terminal::new(terminal.resource.clone()),
            ))),
            ToolResultContent::FileEdit(edit) => Some(Block::Edit(edit.clone())),
            ToolResultContent::EmbeddedResource(embedded) => Some(Block::Embedded {
                data: embedded.data.clone(),
                content_type: embedded.content_type.clone(),
            }),
            ToolResultContent::Resource(resource) => {
                let mut link =
                    ResourceLink::new(resource_name(&resource.uri), resource.uri.clone());
                link.mime_type.clone_from(&resource.content_type);
                link.size = resource.size_hint;
                Some(Block::Ready(ToolCallContent::from(
                    ContentBlock::ResourceLink(link),
                )))
            }
            _ => None,
        })
        .collect();
    (!said.is_empty()).then_some(said)
}

fn terminals(content: Option<&[ToolResultContent]>) -> Vec<&ToolResultTerminalContent> {
    content
        .into_iter()
        .flatten()
        .filter_map(|item| match item {
            ToolResultContent::Terminal(terminal) => Some(terminal),
            _ => None,
        })
        .collect()
}

/// The terminals a call of the running turn names while it runs, which are worth following.
pub(crate) fn running_terminals(chat: &ChatState) -> Vec<String> {
    chat.active_turn
        .iter()
        .flat_map(|turn| &turn.response_parts)
        .filter_map(|part| match part {
            ResponsePart::ToolCall(call) => match &call.tool_call {
                ToolCallState::Running(call) => Some(call.content.as_deref()),
                ToolCallState::PendingResultConfirmation(call) => Some(call.content.as_deref()),
                _ => None,
            },
            _ => None,
        })
        .flat_map(terminals)
        .map(|terminal| terminal.resource.clone())
        .collect()
}

fn request(session_id: &str, ask: &Ask) -> PermissionRequestedNotification {
    let call = ToolCallUpdate::new(
        ask.tool_call_id.clone(),
        ToolCallUpdateFields::new()
            .title(ask.title.clone())
            .status(ToolCallStatus::Pending),
    );
    PermissionRequestedNotification {
        session_id: session_id.to_string(),
        permission_id: ask.permission_id.clone(),
        title: ask.title.clone(),
        description: None,
        subject: Some(permission::subject(call, None)),
        options: ask
            .options
            .iter()
            .map(|option| {
                let kind = if option.kind == ConfirmationOptionKind::Approve {
                    v2::PermissionOptionKind::AllowOnce
                } else {
                    v2::PermissionOptionKind::RejectOnce
                };
                v2::PermissionOption::new(option.id.clone(), option.label.clone(), kind)
            })
            .collect(),
        meta: None,
    }
}

pub(crate) fn held(
    asking: &Asking,
) -> std::sync::MutexGuard<'_, Vec<(Ask, PermissionRequestedNotification)>> {
    asking
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The asks a session holds open, oldest first, each with the request a client is shown.
pub(crate) type Asking = std::sync::Mutex<Vec<(Ask, PermissionRequestedNotification)>>;

/// The questions a session holds open, oldest first, each with the form a client is shown.
pub(crate) type Questioning = std::sync::Mutex<Vec<(Question, ElicitationRequestedNotification)>>;

pub(crate) fn questions(
    questioning: &Questioning,
) -> std::sync::MutexGuard<'_, Vec<(Question, ElicitationRequestedNotification)>> {
    questioning
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

async fn raise_question<X: Send>(
    sink: &Sink<'_, X>,
    questioning: &Questioning,
    chat: &str,
    request: &ChatInputRequest,
) {
    if let Some((question, notification)) = question::raised(sink.session_id, chat, request) {
        elicitation::raise(sink, sink.events, &notification, || {
            questions(questioning).push((question, notification.clone()));
        })
        .await;
    }
}

/// Settles the question `settled` picks with `response`, telling subscribers and answering its
/// transcript entry.
async fn settle<X: Send>(
    sink: &Sink<'_, X>,
    questioning: &Questioning,
    settled: impl Fn(&Question) -> bool,
    response: impl Fn(&Question) -> CreateElicitationResponse,
) {
    let taken: Vec<_> = {
        let mut held = questions(questioning);
        let (taken, kept) = held.drain(..).partition(|(question, _)| settled(question));
        *held = kept;
        taken
    };
    for (question, request) in taken {
        let response = response(&question);
        elicitation::announce(sink.events, &request, &response);
        elicitation::decide(sink, &request, &response).await;
    }
}

/// Records a person's message, its text then a link to each thing it attached, and answers its
/// entry.
async fn record_person<X: Send>(
    sink: &Sink<'_, X>,
    uploads: &files::Store,
    text: String,
    attachments: &[MessageAttachment],
) -> EntryId {
    let mut content = vec![v2::ContentBlock::Text(v2::TextContent::new(text))];
    content.extend(files::links(
        &mut files::locked(uploads),
        sink.session_id,
        attachments,
    ));
    sink.record(move |id| {
        EntryBody::UserMessage(v2::UserMessage::new(fold::minted_message_id(id)).content(content))
    })
    .await
}

/// What a turn's end settles before it is recorded: its open questions, then its links.
async fn closing<X: Send>(
    sink: &Sink<'_, X>,
    questioning: &Questioning,
    linker: &Linker,
    live: bool,
) {
    settle(sink, questioning, |_| true, |_| elicitation::cancelled()).await;
    if live {
        linker.link_open_turn(sink).await;
    }
}

/// Settles the ask `permission_id` names, with the option picked or the one its verdict implies.
async fn resolve<X: Send>(
    sink: &Sink<'_, X>,
    asking: &Asking,
    permission_id: &str,
    option: Option<String>,
    approved: Option<bool>,
) {
    let settled = {
        let mut asks = held(asking);
        let at = asks
            .iter()
            .position(|(ask, _)| ask.permission_id == permission_id);
        at.map(|at| asks.remove(at))
    };
    if let Some((ask, request)) = settled {
        let option = option.or_else(|| approved.and_then(|approved| read_option(&ask, approved)));
        let outcome = option
            .as_deref()
            .map_or_else(permission::cancelled, permission::selected);
        permission::announce(sink.events, &request, &outcome);
        permission::decide_with_own_call(sink, &request, &outcome).await;
    }
}

async fn named_terminal<X: Send>(
    sink: &Sink<'_, X>,
    turn: &mut FoldTurn,
    terminal_id: &str,
    result: Option<TerminalCommandResult>,
) {
    if !fold::holds_terminal(sink, terminal_id).await {
        let opened = v2::TerminalUpdate::new(terminal_id.to_string());
        fold::fold_terminal_update(sink, turn, opened).await;
    }
    if let Some(result) = result {
        exited(sink, turn, terminal_id, result).await;
    }
}

/// A terminal's command exited: its code, and its preview when no output was read from the
/// terminal itself.
async fn exited<X: Send>(
    sink: &Sink<'_, X>,
    turn: &mut FoldTurn,
    terminal_id: &str,
    result: TerminalCommandResult,
) {
    let read = sink
        .find_held(|entry| match &entry.body {
            EntryBody::TerminalUpdate(held) if held.terminal_id.to_string() == terminal_id => {
                Some(held.output.is_value())
            }
            _ => None,
        })
        .await
        .unwrap_or(false);
    let mut update = v2::TerminalUpdate::new(terminal_id.to_string())
        .exit_status(v2::TerminalExitStatus::new().exit_code(result.exit_code));
    if let Some(preview) = result.preview.filter(|_| !read) {
        update = update.output(v2::TerminalOutput::new(
            data_encoding::BASE64.encode(preview.as_bytes()),
        ));
    }
    fold::fold_terminal_update(sink, turn, update).await;
}

/// `sink` recording at `at` when the host said when, else at its own time.
fn stamped<'a, X>(sink: &Sink<'a, X>, at: Option<u64>) -> Sink<'a, X> {
    Sink {
        session_id: sink.session_id,
        transcript: sink.transcript,
        events: sink.events,
        origin: Origin {
            recorded_at: at.or(sink.origin.recorded_at),
            ..sink.origin
        },
    }
}

/// A call's content with what the host holds by reference read, and what the result carries
/// inline held as an upload. A side or an upload that cannot be had leaves its block out.
async fn resolved(
    reader: &Reader,
    uploads: &files::Store,
    session_id: &str,
    chat: &str,
    blocks: Vec<Block>,
) -> Vec<ToolCallContent> {
    let until = tokio::time::Instant::now() + DEADLINE;
    let mut content = Vec::with_capacity(blocks.len());
    for block in blocks {
        let block = match block {
            Block::Ready(block) => Some(block),
            Block::Edit(edit) => diff(reader, chat, &edit, until).await,
            Block::Embedded { data, content_type } => {
                upload_link(uploads, session_id, data, &content_type)
            }
        };
        content.extend(block);
    }
    content
}

/// An edit as the file's path with its text before and after, a creation having no text before
/// and a deletion none after.
async fn diff(
    reader: &Reader,
    chat: &str,
    edit: &ToolResultFileEditContent,
    until: tokio::time::Instant,
) -> Option<ToolCallContent> {
    let path = list::path(&edit.after.as_ref().or(edit.before.as_ref())?.uri)?;
    let (before, after) = tokio::join!(
        side(reader, chat, edit.before.as_ref(), until),
        side(reader, chat, edit.after.as_ref(), until),
    );
    Some(ToolCallContent::Diff(
        Diff::new(path, after?.unwrap_or_default()).old_text(before?),
    ))
}

/// The text on one side of an edit: `Some(None)` for a side the edit does not have, none for one
/// the host does not serve.
async fn side(
    reader: &Reader,
    chat: &str,
    side: Option<&ahp_types::state::FileEditSide>,
    until: tokio::time::Instant,
) -> Option<Option<String>> {
    match side {
        Some(side) => reader
            .content(chat, &side.content.uri, until)
            .await
            .ok()
            .map(Some),
        None => Some(None),
    }
}

fn upload_link(
    uploads: &files::Store,
    session_id: &str,
    data: String,
    content_type: &str,
) -> Option<ToolCallContent> {
    if decoded_size(&data) > MAX_UPLOAD {
        return None;
    }
    data_encoding::BASE64.decode(data.as_bytes()).ok()?;
    let name = format!("result.{}", extension_for(content_type));
    let link = files::locked(uploads).keep_sent(session_id, &name, content_type, data);
    let link: ContentBlock = serde_json::from_value(link).ok()?;
    Some(ToolCallContent::from(link))
}

/// Failed reads of one referenced message the host was asked for, each of which can hold the pump for [`DEADLINE`].
const READS: u8 = 3;

/// The entry holding the place of a message that could not be read, which nothing streams into.
async fn placeholder<X: Send>(sink: &Sink<'_, X>, turn: &mut FoldTurn, message: &str) -> EntryId {
    let entry = sink
        .record(|_| agent_message(message, "[This message could not be read from the host.]"))
        .await;
    turn.interpose(entry);
    entry
}

fn agent_message(message: &str, text: &str) -> EntryBody {
    let content = vec![v2::ContentBlock::Text(v2::TextContent::new(
        text.to_string(),
    ))];
    EntryBody::AgentMessage(v2::AgentMessage::new(message.to_string()).content(content))
}

/// Applies what waits on a read of the host: a call's content, a message or an input held by
/// reference. Answers a message whose read failed and is to be read again.
async fn apply_read<X: Send>(
    sink: &Sink<'_, X>,
    turn: &mut FoldTurn,
    (reader, uploads): (&Reader, &files::Store),
    item: Translated,
) -> Option<Translated> {
    match item {
        Translated::Call {
            chat,
            mut update,
            content,
        } => {
            let content = resolved(reader, uploads, sink.session_id, &chat, content).await;
            match &mut *update {
                SessionUpdate::ToolCall(call) => call.content = content,
                SessionUpdate::ToolCallUpdate(call) => call.fields.content = Some(content),
                _ => {}
            }
            fold::handle_update(sink, (*update).into(), turn).await;
        }
        Translated::Referenced {
            message,
            chat,
            uri,
            failed,
        } => {
            let until = tokio::time::Instant::now() + DEADLINE;
            let read = match reader.content(&chat, &uri, until).await {
                Ok(read) => read,
                Err(why) => {
                    tracing::warn!(
                        session_id = %sink.session_id,
                        message,
                        uri,
                        ?why,
                        "could not read a message held by reference"
                    );
                    let (entry, reads) = match failed {
                        Some(failed) => failed,
                        None => (placeholder(sink, turn, &message).await, 0),
                    };
                    let reads = reads + u8::from(why != NoContent::CutOff);
                    return (reads < READS).then_some(Translated::Referenced {
                        message,
                        chat,
                        uri,
                        failed: Some((entry, reads)),
                    });
                }
            };
            if let Some((entry, _)) = failed {
                sink.update(entry, agent_message(&message, &read)).await;
            } else if !read.is_empty() {
                let update = chunk(&message, &read, false);
                fold::handle_update(sink, update.into(), turn).await;
            }
        }
        Translated::InputRef {
            chat,
            tool_call_id,
            uri,
        } => {
            let until = tokio::time::Instant::now() + DEADLINE;
            let read = reader.content(&chat, &uri, until).await.ok();
            let input = read.map_or(MaybeUndefined::Undefined, |read| {
                MaybeUndefined::Value(parsed(&read))
            });
            fold::amend_held_call(sink, &tool_call_id, |call| call.raw_input(input)).await;
        }
        _ => {}
    }
    None
}

/// What applying an item leaves for the caller.
pub(crate) enum Applied {
    /// A person's message recorded, by the turn or steering message it came with.
    Prompt(String, EntryId),
    /// An item to apply again, the next time the chat's state is read.
    Unread(Box<Translated>),
}

async fn cancelled<X: Send>(sink: &Sink<'_, X>, tool_call_id: &str) {
    let held = sink
        .find_held(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call) if call.tool_call_id.to_string() == tool_call_id => {
                Some((entry.id, call.clone()))
            }
            _ => None,
        })
        .await;
    if let Some((entry, call)) = held {
        sink.update(
            entry,
            EntryBody::ToolCallUpdate(call.status(v2::ToolCallStatus::Cancelled)),
        )
        .await;
    }
}

/// Records `item`, answering a person's message as its key and entry, or an item whose read
/// failed and is to be applied again.
pub(crate) async fn apply<X: Send>(
    sink: &Sink<'_, X>,
    turn: &mut FoldTurn,
    (asking, questioning, uploads, linker): (&Asking, &Questioning, &files::Store, &Linker),
    item: Translated,
    live: bool,
) -> Option<Applied> {
    match item {
        Translated::Questioned { chat, request } => {
            raise_question(sink, questioning, &chat, &request).await;
        }
        Translated::Answered {
            request_id,
            response,
            answers,
        } => {
            settle(
                sink,
                questioning,
                |question| question.request_id == request_id,
                |_| question::response(response.as_ref(), answers.as_ref()),
            )
            .await;
        }
        Translated::Asked(mut ask) => {
            ask.permission_id = question_id::of(sink.session_id, &ask.permission_id);
            let request = request(sink.session_id, &ask);
            permission::raise(sink, sink.events, &request, turn, || {
                held(asking).push((ask, request.clone()));
            })
            .await;
        }
        Translated::Resolved {
            permission_id,
            option,
            approved,
        } => {
            let permission_id = question_id::of(sink.session_id, &permission_id);
            resolve(sink, asking, &permission_id, option, approved).await;
        }
        Translated::User {
            key,
            text,
            attachments,
            at,
        } => {
            let entry = record_person(&stamped(sink, at), uploads, text, &attachments).await;
            turn.interpose(entry);
            return Some(Applied::Prompt(key, entry));
        }
        Translated::Update(update) => {
            fold::handle_update(sink, (*update).into(), turn).await;
        }
        held @ (Translated::Call { .. }
        | Translated::Referenced { .. }
        | Translated::InputRef { .. }) => {
            let unread = apply_read(sink, turn, (&linker.reader, uploads), held).await;
            return unread.map(|item| Applied::Unread(Box::new(item)));
        }
        Translated::Input {
            tool_call_id,
            input,
        } => {
            let input = input.map_or(MaybeUndefined::Undefined, MaybeUndefined::Value);
            fold::amend_held_call(sink, &tool_call_id, |call| call.raw_input(input)).await;
        }
        Translated::Cancelled(tool_call_id) => cancelled(sink, &tool_call_id).await,
        Translated::Terminal {
            terminal_id,
            result,
        } => named_terminal(sink, turn, &terminal_id, result).await,
        Translated::TurnEnd { stop_reason, at } => {
            closing(sink, questioning, linker, live).await;
            end_turn(&stamped(sink, at), stop_reason, live).await;
            *turn = FoldTurn::default();
        }
        Translated::Failed { message, at } => {
            closing(sink, questioning, linker, live).await;
            fail_turn(
                &stamped(sink, at),
                RpcError::new(error_code::INTERNAL_ERROR, message),
                live,
            )
            .await;
            *turn = FoldTurn::default();
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use insta::assert_json_snapshot;
    use serde_json::{Value, json};
    use tokio::sync::{Mutex, broadcast};
    use uniji_server::transcript::{Origin, Sink, Transcript};

    use super::*;
    use crate::testing::FakeHost;

    fn chat(turns: &Value, active: &Value) -> ChatState {
        serde_json::from_value(json!({
            "resource": "ahp-chat:/c",
            "title": "Chat",
            "status": 1,
            "modifiedAt": "2026-12-11T10:00:00Z",
            "turns": turns,
            "activeTurn": active,
        }))
        .expect("a chat state")
    }

    fn message(text: &str) -> Value {
        json!({ "text": text, "origin": { "kind": "user" } })
    }

    async fn fold(states: &[ChatState]) -> Value {
        let bodies: Vec<Value> = entries(states)
            .await
            .iter()
            .map(|entry| serde_json::to_value(&entry.body).expect("a body"))
            .collect();
        json!(bodies)
    }

    async fn linker() -> Linker {
        let host = FakeHost::speaking("1.1.0");
        let client = crate::connect::open(host.transport())
            .await
            .expect("a client");
        Linker {
            reader: Reader::new(Arc::new(std::sync::Mutex::new(client)), None),
            cwd: None,
        }
    }

    async fn entries(states: &[ChatState]) -> Vec<uniji_protocol::entry::TranscriptEntry> {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, _) = broadcast::channel(64);
        let sink = Sink {
            session_id: "ahp-session:/s",
            transcript: &transcript,
            events: &events,
            origin: Origin::default(),
        };
        let mut said = Said::default();
        let mut turn = FoldTurn::default();
        let linker = linker().await;
        let asking = Asking::default();
        let questioning = Questioning::default();
        for state in states {
            for item in translate(&mut said, state, &std::collections::HashMap::new()) {
                apply(
                    &sink,
                    &mut turn,
                    (&asking, &questioning, &files::Store::default(), &linker),
                    item,
                    true,
                )
                .await;
            }
        }
        transcript.lock().await.entries().to_vec()
    }

    #[tokio::test]
    async fn a_finished_turn_is_its_message_thought_reply_call_and_end() {
        let finished = json!([{
            "id": "t1",
            "message": message("List the files."),
            "state": "complete",
            "responseParts": [
                { "kind": "reasoning", "id": "r1", "content": "Use ls." },
                { "kind": "toolCall", "toolCall": {
                    "status": "completed", "toolCallId": "c1", "toolName": "shell",
                    "displayName": "Shell", "invocationMessage": "Running ls",
                    "pastTenseMessage": "Ran ls", "success": true, "confirmed": "not-needed",
                    "content": [{ "type": "text", "text": "a.txt" }]
                } },
                { "kind": "markdown", "id": "m1", "content": "One file: a.txt." }
            ]
        }]);

        assert_json_snapshot!(fold(&[chat(&finished, &Value::Null)]).await);
    }

    #[tokio::test]
    async fn a_streaming_reply_is_said_once_however_often_its_state_is_read() {
        let streaming = |text: &str| {
            chat(
                &json!([]),
                &json!({
                    "id": "t1",
                    "startedAt": "2026-12-11T10:00:00Z",
                    "message": message("Hi"),
                    "responseParts": [{ "kind": "markdown", "id": "m1", "content": text }]
                }),
            )
        };

        let folded = fold(&[streaming("Hel"), streaming("Hello"), streaming("Hello")]).await;

        let replies: Vec<&Value> = folded
            .as_array()
            .expect("entries")
            .iter()
            .filter(|body| body["sessionUpdate"] == "agent_message")
            .collect();
        assert_eq!(replies.len(), 1, "{folded:#}");
        let said: String = replies[0]["content"]
            .as_array()
            .expect("blocks")
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect();
        assert_eq!(said, "Hello", "{folded:#}");
    }

    #[tokio::test]
    async fn a_running_calls_new_output_reaches_its_entry_without_a_status_change() {
        let running = |output: Value| {
            chat(
                &json!([]),
                &json!({
                    "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Go"),
                    "responseParts": [{ "kind": "toolCall", "toolCall": {
                        "status": "running", "toolCallId": "c1", "toolName": "shell",
                        "displayName": "Shell", "invocationMessage": "Running ls",
                        "confirmed": "not-needed", "content": output
                    } }]
                }),
            )
        };

        let folded = fold(&[
            running(json!([{ "type": "text", "text": "a" }])),
            running(json!([{ "type": "text", "text": "a b" }])),
        ])
        .await;

        assert_eq!(
            call_of(&folded)["content"][0]["content"]["text"],
            "a b",
            "{folded:#}"
        );
    }

    #[tokio::test]
    async fn a_cancelled_turn_ends_cancelled_and_a_failed_one_records_its_error() {
        let ended = json!([
            { "id": "t1", "message": message("a"), "state": "cancelled", "responseParts": [] },
            { "id": "t2", "message": message("b"), "state": "error", "responseParts": [
                { "kind": "error", "error": { "errorType": "rate_limit", "message": "Slow down" } }
            ] }
        ]);

        assert_json_snapshot!(fold(&[chat(&ended, &Value::Null)]).await);
    }

    fn call_of(folded: &Value) -> &Value {
        folded
            .as_array()
            .expect("entries")
            .iter()
            .find(|body| body["sessionUpdate"] == "tool_call_update")
            .unwrap_or_else(|| panic!("no call in {folded:#}"))
    }

    #[tokio::test]
    async fn a_call_carries_its_tool_name_and_whole_input() {
        let call = |state: Value| {
            chat(
                &json!([]),
                &json!({
                    "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Go"),
                    "responseParts": [{ "kind": "toolCall", "toolCall": state }]
                }),
            )
        };
        let streaming = call(json!({
            "status": "streaming", "toolCallId": "c1", "toolName": "run_in_terminal",
            "displayName": "Terminal", "partialInput": "{\"command\": \"l"
        }));
        let running = call(json!({
            "status": "running", "toolCallId": "c1", "toolName": "run_in_terminal",
            "displayName": "Terminal", "invocationMessage": "Running ls",
            "toolInput": "{\"command\": \"ls\"}", "confirmed": "not-needed"
        }));

        let partial = fold(std::slice::from_ref(&streaming)).await;
        assert_eq!(call_of(&partial)["name"], "run_in_terminal", "{partial:#}");
        assert!(call_of(&partial).get("rawInput").is_none(), "{partial:#}");

        let whole = fold(&[streaming.clone(), running.clone()]).await;
        assert_eq!(
            call_of(&whole)["rawInput"],
            json!({ "command": "ls" }),
            "{whole:#}"
        );

        let referenced = call(json!({
            "status": "running", "toolCallId": "c1", "toolName": "run_in_terminal",
            "displayName": "Terminal", "invocationMessage": "Running ls",
            "toolInput": { "uri": "ahp-content:/input/c1" }, "confirmed": "not-needed"
        }));
        let moved = fold(&[streaming, running, referenced]).await;
        assert!(call_of(&moved).get("rawInput").is_none(), "{moved:#}");
    }

    #[tokio::test]
    async fn a_result_added_to_a_named_terminal_sets_its_exit() {
        let running = |terminal: Value| {
            chat(
                &json!([]),
                &json!({
                    "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Go"),
                    "responseParts": [{ "kind": "toolCall", "toolCall": {
                        "status": "running", "toolCallId": "c1", "toolName": "run_in_terminal",
                        "displayName": "Terminal", "invocationMessage": "Running ls",
                        "confirmed": "not-needed", "content": [terminal]
                    } }]
                }),
            )
        };
        let named = json!({ "type": "terminal", "resource": "ahp-terminal:/t1", "title": "ls" });
        let mut settled = named.clone();
        settled["result"] = json!({ "exitCode": 2 });

        let folded = fold(&[running(named), running(settled)]).await;

        let terminal = folded
            .as_array()
            .into_iter()
            .flatten()
            .find(|body| body["sessionUpdate"] == "terminal_update")
            .unwrap_or_else(|| panic!("no terminal in {folded:#}"));
        assert_eq!(terminal["exitStatus"]["exitCode"], 2, "{folded:#}");
    }

    #[tokio::test]
    async fn a_failed_call_shows_its_error_text() {
        let finished = json!([{
            "id": "t1", "message": message("Read it."), "state": "complete",
            "responseParts": [{ "kind": "toolCall", "toolCall": {
                "status": "completed", "toolCallId": "c1", "toolName": "read_file",
                "displayName": "Read", "invocationMessage": "Reading a.txt",
                "pastTenseMessage": "Read a.txt", "success": false, "confirmed": "not-needed",
                "error": { "message": "No such file", "code": "ENOENT" }
            } }]
        }]);

        let folded = fold(&[chat(&finished, &Value::Null)]).await;

        let call = call_of(&folded);
        assert_eq!(call["status"], "failed", "{folded:#}");
        assert_eq!(
            call["content"][0]["content"]["text"], "No such file",
            "{folded:#}"
        );
    }

    #[tokio::test]
    async fn a_notification_is_said_once_however_often_its_state_is_read() {
        let notified = chat(
            &json!([]),
            &json!({
                "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Go"),
                "responseParts": [{ "kind": "systemNotification", "content": "Task ended" }]
            }),
        );

        let folded = fold(&[notified.clone(), notified]).await;

        let said = folded
            .as_array()
            .expect("entries")
            .iter()
            .filter(|body| body["sessionUpdate"] == "agent_message")
            .count();
        assert_eq!(said, 1, "{folded:#}");
    }

    fn running_call(status: &str, input: &str, content: &Value) -> ChatState {
        chat(
            &json!([]),
            &json!({
                "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Go"),
                "responseParts": [{ "kind": "toolCall", "toolCall": {
                    "status": status, "toolCallId": "c1", "toolName": "edit",
                    "displayName": "Edit", "invocationMessage": "Editing",
                    "pastTenseMessage": "Edited", "success": true, "confirmed": "not-needed",
                    "toolInput": { "uri": input }, "content": content
                } }]
            }),
        )
    }

    fn said_of(states: &[ChatState]) -> Vec<Translated> {
        let mut said = Said::default();
        let steered = std::collections::HashMap::new();
        states
            .iter()
            .flat_map(|state| translate(&mut said, state, &steered))
            .collect()
    }

    #[test]
    fn content_already_resolved_is_not_resolved_again_when_only_the_call_moves_on() {
        let content =
            json!([{ "type": "embeddedResource", "data": "AAAA", "contentType": "image/png" }]);

        let items = said_of(&[
            running_call("running", "ahp-chat:/c/input", &content),
            running_call("completed", "ahp-chat:/c/input", &content),
        ]);

        let resolving = items
            .iter()
            .filter(|item| matches!(item, Translated::Call { .. }))
            .count();
        assert_eq!(resolving, 1, "{items:#?}");
    }

    #[test]
    fn an_input_reference_replaced_by_another_is_read_again() {
        let none = json!([]);

        let items = said_of(&[
            running_call("running", "ahp-chat:/c/input-1", &none),
            running_call("running", "ahp-chat:/c/input-2", &none),
        ]);

        let read: Vec<&str> = items
            .iter()
            .filter_map(|item| match item {
                Translated::InputRef { uri, .. } => Some(uri.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(read, ["ahp-chat:/c/input-1", "ahp-chat:/c/input-2"]);
    }

    #[test]
    fn an_embedded_result_over_the_upload_limit_is_not_held() {
        let over = "A".repeat(usize::try_from(MAX_UPLOAD).unwrap() * 4 / 3 + 16);

        let held = upload_link(
            &files::Store::default(),
            "ahp-session:/s",
            over,
            "image/png",
        );

        assert!(held.is_none());
    }

    #[test]
    fn a_markdown_title_reads_its_links_as_text_or_the_file_they_name() {
        let title = |markdown: &str| {
            text(&StringOrMarkdown::Markdown {
                markdown: markdown.to_string(),
            })
        };

        assert_eq!(
            title("Reading [](file:///a/b%20c.rs#1-5)"),
            "Reading b c.rs"
        );
        assert_eq!(
            title("Opened [the docs](https://x.test/d)"),
            "Opened the docs"
        );
        assert_eq!(
            title("Searching for `[a](b)` in [x] and [y]"),
            "Searching for `[a](b)` in [x] and [y]"
        );
        assert_eq!(title("See [docs](https://x.test/a(b)) now"), "See docs now");
    }

    #[tokio::test]
    async fn a_turn_is_dated_by_when_the_host_started_it_and_how_long_it_ran() {
        let finished = json!([{
            "id": "t1", "message": message("Hi"), "state": "complete",
            "startedAt": "2026-12-11T10:00:00Z", "duration": 4500,
            "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Hello" }]
        }]);

        let held = entries(&[chat(&finished, &Value::Null)]).await;

        let started = 1_796_983_200_000;
        assert_eq!(held.first().map(|entry| entry.recorded_at), Some(started));
        assert_eq!(
            held.last().map(|entry| entry.recorded_at),
            Some(started + 4500)
        );
    }
}
