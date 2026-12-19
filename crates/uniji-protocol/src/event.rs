//! [`Event`]: a notification a server pushes to every promoted client, typed by
//! its method, and the `session/update` encoding the session-level ones share.
//! The protocol specification's *Transcript* page, § Notifications, states the
//! rules.

use serde::Serialize;
use serde_json::Value;

use crate::account::{AccountChangedNotification, AccountRemovedNotification};
use crate::auth::AgentAuthChangedNotification;
use crate::backend::BackendChangedNotification;
use crate::elicitation::{
    ElicitationCompleteNotification, ElicitationRequestedNotification,
    ElicitationResolvedNotification,
};
use crate::entry::{self, PlanRemovedNotification, TranscriptReplacedNotification};
use crate::envelope::Envelope;
use crate::meta::key;
use crate::notification;
use crate::permission::{PermissionRequestedNotification, PermissionResolvedNotification};
use crate::prompt::{
    SessionNoticeNotification, SessionPromptSuggestionsUpdateNotification, StateUpdateNotification,
    TurnState,
};
use crate::sequence::{Seq, SeqMeta, Sequenced, Topic};
use crate::session::{
    CursorUpdateNotification, ReplayCompleteNotification, ServerStoppingNotification,
    SessionChangedNotification, SessionCommandsChangedNotification, SessionDeletedNotification,
    SessionId, SessionRewoundNotification, SessionUsage, SessionUsageChangedNotification,
};
use crate::session_options::SessionConfigChangedNotification;
use crate::update::{EntryMeta, EntryOp, SessionUpdateMeta, SessionUpdateNotification, UsageMeta};

/// A notification under a method outside [`crate::notification`], such as a
/// linked extension's. Its params are that method's own, carried as a value.
#[derive(Debug, Clone, PartialEq)]
pub struct ExtensionEvent {
    /// The notification's method.
    pub method: &'static str,
    /// The session whose topic the event is on. `None` puts it on no topic, so it
    /// reaches every promoted connection whatever it subscribed to.
    pub session_id: Option<SessionId>,
    /// The notification's params, as sent.
    pub params: Value,
}

/// Pushed by a server to every promoted client, unprompted.
///
/// The variant name is not on the wire — the notification's `method` carries
/// it, so tagging the params too would duplicate it.
#[derive(Debug, Clone, PartialEq)]
// A client handles every event exhaustively, so a new event must break it.
#[allow(clippy::exhaustive_enums)]
pub enum Event {
    /// A transcript entry, whole.
    TranscriptEntry(entry::TranscriptEntryNotification),
    /// A chunk appended to a transcript entry that grows.
    TranscriptAppend(entry::TranscriptAppendNotification),
    /// A patch to a transcript entry already sent.
    TranscriptUpdate(entry::TranscriptUpdateNotification),
    /// A session's row in the session list, whole, after any change to it.
    SessionChanged(SessionChangedNotification),
    /// A session and its transcript are gone for good.
    SessionDeleted(SessionDeletedNotification),
    /// A session's configuration options changed.
    SessionConfigChanged(SessionConfigChangedNotification),
    /// The agent's slash menu for a session changed.
    SessionCommandsChanged(SessionCommandsChangedNotification),
    /// The agent raised a notice outside the transcript.
    SessionNotice(SessionNoticeNotification),
    /// A plan whose entry was just patched empty is gone.
    PlanRemoved(PlanRemovedNotification),
    /// The prompts the agent suggests sending next.
    SessionPromptSuggestionsUpdate(SessionPromptSuggestionsUpdateNotification),
    /// A position `session/fork` or `session/rewind` takes.
    CursorUpdate(CursorUpdateNotification),
    /// A session was rewound to a cursor.
    SessionRewound(SessionRewoundNotification),
    /// A session started a turn, waits on a person, or went idle.
    StateUpdate(StateUpdateNotification),
    /// A reading of how full a session's context window is.
    SessionUsageChanged(SessionUsageChangedNotification),
    /// The history a `session/resume` with `replayFrom` asked for has all been sent.
    ReplayComplete(ReplayCompleteNotification),
    /// A session's transcript no longer extends the snapshot a client holds.
    TranscriptReplaced(TranscriptReplacedNotification),
    /// An account's usage was read again.
    AccountChanged(AccountChangedNotification),
    /// An account is gone.
    AccountRemoved(AccountRemovedNotification),
    /// An agent read its sign-in again.
    AuthChanged(AgentAuthChangedNotification),
    /// The server's link to a backend moved.
    BackendChanged(BackendChangedNotification),
    /// The server is about to close every connection and stop.
    ServerStopping(ServerStoppingNotification),
    /// An agent asks a person to allow something.
    PermissionRequested(PermissionRequestedNotification),
    /// A permission request was answered or withdrawn.
    PermissionResolved(PermissionResolvedNotification),
    /// An agent asks a person to fill in a form.
    ElicitationRequested(ElicitationRequestedNotification),
    /// An elicitation was answered or withdrawn.
    ElicitationResolved(ElicitationResolvedNotification),
    /// The page a URL elicitation opened is done with. Never pushed to every client: only the
    /// connections asked the elicitation are sent ACP's `elicitation/complete`.
    ElicitationComplete(ElicitationCompleteNotification),
    /// A notification under a method this enum does not model.
    Extension(ExtensionEvent),
}

impl Event {
    /// The method this event is sent under.
    #[must_use]
    pub fn method(&self) -> &'static str {
        match self {
            Self::TranscriptEntry(_)
            | Self::TranscriptAppend(_)
            | Self::TranscriptUpdate(_)
            | Self::SessionConfigChanged(_)
            | Self::SessionCommandsChanged(_)
            | Self::SessionNotice(_)
            | Self::PlanRemoved(_)
            | Self::SessionPromptSuggestionsUpdate(_)
            | Self::CursorUpdate(_)
            | Self::SessionRewound(_)
            | Self::StateUpdate(_)
            | Self::SessionUsageChanged(_)
            | Self::ReplayComplete(_) => notification::SESSION_UPDATE,
            Self::SessionChanged(_) => notification::SESSION_CHANGED,
            Self::SessionDeleted(_) => notification::SESSION_DELETED,
            Self::TranscriptReplaced(_) => notification::SESSION_TRANSCRIPT_REPLACED,
            Self::AccountChanged(_) => notification::ACCOUNT_CHANGED,
            Self::AccountRemoved(_) => notification::ACCOUNT_REMOVED,
            Self::AuthChanged(_) => notification::AUTH_CHANGED,
            Self::BackendChanged(_) => notification::BACKEND_CHANGED,
            Self::ServerStopping(_) => notification::SERVER_STOPPING,
            Self::PermissionRequested(_) => notification::PERMISSION_REQUESTED,
            Self::PermissionResolved(_) => notification::PERMISSION_RESOLVED,
            Self::ElicitationRequested(_) => notification::ELICITATION_REQUESTED,
            Self::ElicitationResolved(_) => notification::ELICITATION_RESOLVED,
            Self::ElicitationComplete(_) => crate::question::COMPLETE_ELICITATION,
            Self::Extension(event) => event.method,
        }
    }

    /// The params as they go on the wire.
    ///
    /// # Errors
    ///
    /// When the params do not serialize.
    pub fn params(&self) -> Result<Value, serde_json::Error> {
        if let Some(update) = self.session_update()? {
            return serde_json::to_value(update);
        }
        match self {
            Self::SessionChanged(params) => serde_json::to_value(params),
            Self::SessionDeleted(params) => serde_json::to_value(params),
            Self::TranscriptReplaced(params) => serde_json::to_value(params),
            Self::AccountChanged(params) => serde_json::to_value(params),
            Self::AccountRemoved(params) => serde_json::to_value(params),
            Self::AuthChanged(params) => serde_json::to_value(params),
            Self::BackendChanged(params) => serde_json::to_value(params),
            Self::ServerStopping(params) => serde_json::to_value(params),
            Self::PermissionRequested(params) => serde_json::to_value(params),
            Self::PermissionResolved(params) => serde_json::to_value(params),
            Self::ElicitationRequested(params) => serde_json::to_value(params),
            Self::ElicitationResolved(params) => serde_json::to_value(params),
            Self::ElicitationComplete(params) => {
                serde_json::to_value(crate::question::elicitation_complete(params))
            }
            Self::Extension(event) => Ok(event.params.clone()),
            _ => Ok(Value::Null),
        }
    }

    /// The `session/update` this event is sent as, unsequenced; `None` for an
    /// event sent under a method of its own.
    fn session_update(&self) -> Result<Option<SessionUpdateNotification>, serde_json::Error> {
        let (session_id, update, entry) = match self {
            Self::TranscriptEntry(params) => (
                &params.session_id,
                serde_json::to_value(&params.entry.body)?,
                Some(EntryMeta::add(&params.entry)),
            ),
            Self::TranscriptAppend(params) => {
                let target = &params.target;
                let mut update = serde_json::Map::new();
                update.insert(TAG.into(), target.session_update.clone().into());
                update.insert(target.id_key.clone(), target.id.clone().into());
                update.insert(target.member().into(), params.content.clone());
                (
                    &params.session_id,
                    Value::Object(update),
                    Some(EntryMeta::append(params.entry_id, params.at)),
                )
            }
            Self::TranscriptUpdate(params) => (
                &params.session_id,
                Value::Object(params.body.0.clone()),
                Some(EntryMeta::patch(params.entry_id, params.at)),
            ),
            Self::SessionUsageChanged(params) => {
                (&params.session_id, usage_update(&params.usage)?, None)
            }
            Self::StateUpdate(params) => (&params.session_id, tagged(params, STATE_UPDATE)?, None),
            Self::ReplayComplete(params) => {
                (&params.session_id, tagged(params, REPLAY_COMPLETE)?, None)
            }
            Self::SessionConfigChanged(params) => (
                &params.session_id,
                tagged(params, CONFIG_OPTION_UPDATE)?,
                None,
            ),
            Self::SessionCommandsChanged(params) => (
                &params.session_id,
                tagged(params, AVAILABLE_COMMANDS_UPDATE)?,
                None,
            ),
            Self::SessionNotice(params) => (&params.session_id, tagged(params, NOTICE)?, None),
            Self::PlanRemoved(params) => (&params.session_id, tagged(params, PLAN_REMOVED)?, None),
            Self::SessionPromptSuggestionsUpdate(params) => (
                &params.session_id,
                tagged(params, PROMPT_SUGGESTIONS_UPDATE)?,
                None,
            ),
            Self::CursorUpdate(params) => {
                (&params.session_id, tagged(params, CURSOR_UPDATE)?, None)
            }
            Self::SessionRewound(params) => {
                (&params.session_id, tagged(params, SESSION_REWOUND)?, None)
            }
            _ => return Ok(None),
        };
        Ok(Some(SessionUpdateNotification {
            session_id: session_id.clone(),
            update,
            meta: entry.map(|entry| SessionUpdateMeta {
                seq: None,
                entry: Some(entry),
            }),
        }))
    }

    /// The event as an unsequenced notification.
    ///
    /// # Errors
    ///
    /// When the params do not serialize.
    pub fn into_envelope(self) -> Result<Envelope, serde_json::Error> {
        self.into_sequenced_envelope(None)
    }

    /// The topic this event belongs to; `None` for a [`Self::BackendChanged`], a
    /// [`Self::ServerStopping`], and an [`ExtensionEvent`] that names no session.
    #[must_use]
    pub fn topic(&self) -> Option<Topic> {
        let session = |id: &str| Some(Topic::Session(id.to_string()));
        match self {
            Self::TranscriptEntry(params) => session(&params.session_id),
            Self::TranscriptAppend(params) => session(&params.session_id),
            Self::TranscriptUpdate(params) => session(&params.session_id),
            Self::PermissionRequested(params) => session(&params.session_id),
            Self::PermissionResolved(params) => session(&params.session_id),
            Self::ElicitationRequested(params) => session(&params.session_id),
            Self::ElicitationResolved(params) => session(&params.session_id),
            Self::ElicitationComplete(params) => session(&params.session_id),
            Self::Extension(event) => event.session_id.as_deref().and_then(session),
            Self::SessionConfigChanged(params) => session(&params.session_id),
            Self::SessionCommandsChanged(params) => session(&params.session_id),
            Self::SessionNotice(params) => session(&params.session_id),
            Self::PlanRemoved(params) => session(&params.session_id),
            Self::SessionPromptSuggestionsUpdate(params) => session(&params.session_id),
            Self::CursorUpdate(params) => session(&params.session_id),
            Self::SessionRewound(params) => session(&params.session_id),
            Self::StateUpdate(params) => session(&params.session_id),
            Self::SessionUsageChanged(params) => session(&params.session_id),
            Self::ReplayComplete(params) => session(&params.session_id),
            Self::TranscriptReplaced(params) => session(&params.session_id),
            Self::SessionChanged(_) | Self::SessionDeleted(_) => Some(Topic::Sessions),
            Self::AccountChanged(_) | Self::AccountRemoved(_) => Some(Topic::Accounts),
            Self::AuthChanged(_) => Some(Topic::Auth),
            Self::BackendChanged(_) | Self::ServerStopping(_) => None,
        }
    }

    /// Whether this event is a record of its session, sequenced where the server wrote it: true for
    /// the transcript's events and a configuration change. The protocol specification's
    /// *Subscriptions* page tables which.
    #[must_use]
    pub fn is_recorded(&self) -> bool {
        matches!(
            self,
            Self::TranscriptEntry(_)
                | Self::TranscriptAppend(_)
                | Self::TranscriptUpdate(_)
                | Self::SessionConfigChanged(_)
        )
    }

    /// The `idle` that ends a turn: one carrying a stop reason.
    #[must_use]
    pub fn turn_end(&self) -> Option<&StateUpdateNotification> {
        match self {
            Self::StateUpdate(update)
                if update.state == TurnState::Idle && update.stop_reason.is_some() =>
            {
                Some(update)
            }
            _ => None,
        }
    }

    /// Builds the notification. A sequenced event carries `seq` and its topic under
    /// `_meta["sh.uniji/seq"]`.
    ///
    /// # Errors
    ///
    /// When the params do not serialize.
    pub fn into_sequenced_envelope(self, seq: Option<Seq>) -> Result<Envelope, serde_json::Error> {
        let method = self.method();
        let stamp = seq.zip(self.topic()).map(|(seq, topic)| SeqMeta {
            seq,
            topic: topic.to_string(),
        });
        let params = if let Some(mut update) = self.session_update()? {
            if stamp.is_some() {
                update.meta.get_or_insert_default().seq = stamp;
            }
            serde_json::to_value(update)?
        } else {
            match self {
                Self::SessionChanged(params) => {
                    serde_json::to_value(Sequenced::new(params, stamp))?
                }
                Self::SessionDeleted(params) => {
                    serde_json::to_value(Sequenced::new(params, stamp))?
                }
                Self::AccountChanged(params) => {
                    serde_json::to_value(Sequenced::new(params, stamp))?
                }
                Self::AccountRemoved(params) => {
                    serde_json::to_value(Sequenced::new(params, stamp))?
                }
                Self::AuthChanged(params) => serde_json::to_value(Sequenced::new(params, stamp))?,
                live_only => live_only.params()?,
            }
        };
        Ok(Envelope::notification(method, params))
    }

    /// Decode a notification back into an event — the client half of
    /// [`Event::into_envelope`]. `None` for a method this build does not know,
    /// or a `session/update` it cannot place, which a client must tolerate.
    ///
    /// # Errors
    ///
    /// When the params do not decode as the method's.
    pub fn from_notification(
        method: &str,
        params: Value,
    ) -> Option<Result<Self, serde_json::Error>> {
        let event = match method {
            notification::SESSION_UPDATE => return Self::from_session_update(params),
            notification::SESSION_CHANGED => {
                serde_json::from_value(params).map(Self::SessionChanged)
            }
            notification::SESSION_DELETED => {
                serde_json::from_value(params).map(Self::SessionDeleted)
            }
            notification::SESSION_TRANSCRIPT_REPLACED => {
                serde_json::from_value(params).map(Self::TranscriptReplaced)
            }
            notification::ACCOUNT_CHANGED => {
                serde_json::from_value(params).map(Self::AccountChanged)
            }
            notification::ACCOUNT_REMOVED => {
                serde_json::from_value(params).map(Self::AccountRemoved)
            }
            notification::AUTH_CHANGED => serde_json::from_value(params).map(Self::AuthChanged),
            notification::BACKEND_CHANGED => {
                serde_json::from_value(params).map(Self::BackendChanged)
            }
            notification::SERVER_STOPPING => {
                serde_json::from_value(params).map(Self::ServerStopping)
            }
            notification::PERMISSION_REQUESTED => {
                serde_json::from_value(params).map(Self::PermissionRequested)
            }
            notification::PERMISSION_RESOLVED => {
                serde_json::from_value(params).map(Self::PermissionResolved)
            }
            notification::ELICITATION_REQUESTED => {
                serde_json::from_value(params).map(Self::ElicitationRequested)
            }
            notification::ELICITATION_RESOLVED => {
                serde_json::from_value(params).map(Self::ElicitationResolved)
            }
            _ => return None,
        };
        Some(event)
    }

    fn from_session_update(params: Value) -> Option<Result<Self, serde_json::Error>> {
        let notification: SessionUpdateNotification = match serde_json::from_value(params) {
            Ok(notification) => notification,
            Err(error) => return Some(Err(error)),
        };
        let SessionUpdateNotification {
            session_id,
            update,
            meta,
        } = notification;
        if let Some(entry) = meta.and_then(|meta| meta.entry) {
            return transcript_event(session_id, update, &entry);
        }
        let tag = update.get(TAG).and_then(Value::as_str)?.to_string();
        let event = match tag.as_str() {
            STATE_UPDATE => untagged(session_id, update).map(Self::StateUpdate),
            REPLAY_COMPLETE => untagged(session_id, update).map(Self::ReplayComplete),
            CONFIG_OPTION_UPDATE => untagged(session_id, update).map(Self::SessionConfigChanged),
            AVAILABLE_COMMANDS_UPDATE => {
                untagged(session_id, update).map(Self::SessionCommandsChanged)
            }
            NOTICE => untagged(session_id, update).map(Self::SessionNotice),
            PLAN_REMOVED => untagged(session_id, update).map(Self::PlanRemoved),
            PROMPT_SUGGESTIONS_UPDATE => {
                untagged(session_id, update).map(Self::SessionPromptSuggestionsUpdate)
            }
            CURSOR_UPDATE => untagged(session_id, update).map(Self::CursorUpdate),
            SESSION_REWOUND => untagged(session_id, update).map(Self::SessionRewound),
            USAGE_UPDATE => read_usage(update).map(|usage| {
                Self::SessionUsageChanged(SessionUsageChangedNotification { session_id, usage })
            }),
            _ => return None,
        };
        Some(event)
    }
}

const TAG: &str = "sessionUpdate";
const STATE_UPDATE: &str = "state_update";
const USAGE_UPDATE: &str = "usage_update";
const REPLAY_COMPLETE: &str = "replay_complete";
const CONFIG_OPTION_UPDATE: &str = "config_option_update";
const AVAILABLE_COMMANDS_UPDATE: &str = "available_commands_update";
const NOTICE: &str = "notice";
const PLAN_REMOVED: &str = "plan_removed";
const PROMPT_SUGGESTIONS_UPDATE: &str = "prompt_suggestions_update";
const CURSOR_UPDATE: &str = "cursor_update";
const SESSION_REWOUND: &str = "session_rewound";

/// A session-level push as ACP's update: its own members, with the tag in
/// place of `sessionId`.
fn tagged(params: &impl Serialize, tag: &str) -> Result<Value, serde_json::Error> {
    let mut value = serde_json::to_value(params)?;
    if let Some(members) = value.as_object_mut() {
        members.remove("sessionId");
        members.insert(TAG.into(), tag.into());
    }
    Ok(value)
}

fn untagged<T: serde::de::DeserializeOwned>(
    session_id: SessionId,
    mut update: Value,
) -> Result<T, serde_json::Error> {
    if let Some(members) = update.as_object_mut() {
        members.remove(TAG);
        members.insert("sessionId".into(), session_id.into());
    }
    serde_json::from_value(update)
}

fn usage_update(usage: &SessionUsage) -> Result<Value, serde_json::Error> {
    let mut value = serde_json::to_value(usage)?;
    if let Some(members) = value.as_object_mut() {
        members.remove("measuredAt");
        members.insert(TAG.into(), USAGE_UPDATE.into());
        members.insert(
            "_meta".into(),
            serde_json::json!({
                key::USAGE: UsageMeta { measured_at: usage.measured_at },
            }),
        );
    }
    Ok(value)
}

fn read_usage(mut update: Value) -> Result<SessionUsage, serde_json::Error> {
    if let Some(members) = update.as_object_mut() {
        let measured_at = members
            .remove("_meta")
            .and_then(|mut meta| meta.get_mut(key::USAGE).map(Value::take))
            .and_then(|usage| usage.get("measuredAt").cloned());
        members.remove(TAG);
        if let Some(measured_at) = measured_at {
            members.insert("measuredAt".into(), measured_at);
        }
    }
    serde_json::from_value(update)
}

/// `None` for an operation, or a chunk, this build does not know.
fn transcript_event(
    session_id: SessionId,
    update: Value,
    entry: &EntryMeta,
) -> Option<Result<Event, serde_json::Error>> {
    let at = entry.at.unwrap_or_default();
    let event = match entry.op {
        EntryOp::Add => serde_json::from_value(update).map(|body| {
            Event::TranscriptEntry(entry::TranscriptEntryNotification {
                session_id,
                entry: entry::TranscriptEntry {
                    id: entry.id,
                    turn: entry.turn.unwrap_or_default(),
                    recorded_at: entry.recorded_at.unwrap_or_default(),
                    updated_at: entry.updated_at.unwrap_or_default(),
                    body,
                },
            })
        }),
        EntryOp::Append => {
            let target = entry::ChunkTarget::of_update(&update)?;
            let Some(content) = update.get(target.member()).filter(|held| !held.is_null()) else {
                return Some(Err(serde::de::Error::missing_field(target.member())));
            };
            let content = content.clone();
            Ok(Event::TranscriptAppend(
                entry::TranscriptAppendNotification {
                    session_id,
                    entry_id: entry.id,
                    target,
                    content,
                    at,
                },
            ))
        }
        EntryOp::Patch => serde_json::from_value(update).map(|body| {
            Event::TranscriptUpdate(entry::TranscriptUpdateNotification {
                session_id,
                entry_id: entry.id,
                body,
                at,
            })
        }),
        EntryOp::Other(_) => return None,
    };
    Some(event)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::AdvertisedBackend;
    use crate::elicitation::{
        CreateElicitationResponse, ElicitationId, ElicitationSchema, RaisedMode,
    };
    use crate::entry::v2;
    use crate::prompt::PromptSuggestion;
    use crate::session::{SessionInfo, SessionInfoMeta};
    use serde_json::json;

    #[test]
    fn an_extensions_notification_is_not_a_core_event() {
        let params = serde_json::json!({"sessionId": "s", "reviewId": "rv_1"});
        assert!(Event::from_notification("review/updated", params).is_none());
    }

    #[test]
    fn an_extension_event_carries_its_method_topic_and_params() {
        let params = serde_json::json!({"sessionId": "s", "n": 1});
        let event = Event::Extension(ExtensionEvent {
            method: "review/updated",
            session_id: Some("s".to_string()),
            params: params.clone(),
        });
        assert_eq!(event.method(), "review/updated");
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert_eq!(event.params().expect("serializes"), params);
    }

    #[test]
    fn an_extension_event_naming_no_session_is_on_no_topic_and_never_sequenced() {
        let params = json!({"commands": []});
        let event = Event::Extension(ExtensionEvent {
            method: "server/registry_changed",
            session_id: None,
            params: params.clone(),
        });
        assert_eq!(event.topic(), None);
        assert_eq!(
            wire(&event, Some(7)),
            json!({"method": "server/registry_changed", "params": params})
        );
    }

    fn round_trip(event: &Event) -> Event {
        let Envelope::Notification { method, params } = event
            .clone()
            .into_envelope()
            .expect("becomes a notification")
        else {
            panic!("an event is a notification");
        };
        Event::from_notification(&method, params.expect("carries params"))
            .expect("method is known")
            .expect("params decode")
    }

    fn wire(event: &Event, seq: Option<Seq>) -> Value {
        let Envelope::Notification { method, params } = event
            .clone()
            .into_sequenced_envelope(seq)
            .expect("becomes a notification")
        else {
            panic!("an event is a notification");
        };
        json!({"method": method, "params": params})
    }

    fn entry_event(id: u64, body: Value) -> Event {
        Event::TranscriptEntry(entry::TranscriptEntryNotification {
            session_id: "s1".to_string(),
            entry: entry::TranscriptEntry {
                id,
                turn: 1,
                recorded_at: 1_758_870_005_000,
                updated_at: 0,
                body: serde_json::from_value(body).unwrap(),
            },
        })
    }

    fn agent_message() -> Value {
        json!({"sessionUpdate": "agent_message", "messageId": "msg_3",
               "content": [{"type": "text", "text": "Sure — "}]})
    }

    fn append_event(body: &Value, content: Value) -> Event {
        let held: entry::EntryBody = serde_json::from_value(body.clone()).unwrap();
        Event::TranscriptAppend(entry::TranscriptAppendNotification {
            session_id: "s1".to_string(),
            entry_id: 8,
            target: held.chunk_target().expect("grows"),
            content,
            at: 1_758_870_005_123,
        })
    }

    fn patch_event() -> Event {
        Event::TranscriptUpdate(entry::TranscriptUpdateNotification {
            session_id: "s1".to_string(),
            entry_id: 3,
            body: serde_json::from_value(json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_1", "status": "in_progress"})).unwrap(),
            at: 1_758_870_005_200,
        })
    }

    fn usage_event() -> Event {
        Event::SessionUsageChanged(SessionUsageChangedNotification {
            session_id: "s1".to_string(),
            usage: crate::session::SessionUsage {
                used: 41_200,
                size: 200_000,
                measured_at: 1_758_870_120_000,
                cost: None,
            },
        })
    }

    fn former_pushes() -> Vec<Event> {
        vec![
            entry_event(8, agent_message()),
            append_event(
                &agent_message(),
                json!({"type": "text", "text": "here it is."}),
            ),
            patch_event(),
            Event::StateUpdate(StateUpdateNotification::turn_ended(
                "s1".into(),
                "end_turn".into(),
                None,
            )),
            usage_event(),
            Event::SessionConfigChanged(SessionConfigChangedNotification {
                session_id: "s1".into(),
                config_options: Vec::new(),
            }),
            Event::SessionCommandsChanged(SessionCommandsChangedNotification {
                session_id: "s1".into(),
                update: v2::AvailableCommandsUpdate::new(Vec::new()),
            }),
            Event::SessionNotice(SessionNoticeNotification {
                session_id: "s1".into(),
                notice: serde_json::from_value(
                    json!({"severity": "warning", "title": "MCP server unavailable"}),
                )
                .unwrap(),
            }),
            Event::SessionPromptSuggestionsUpdate(SessionPromptSuggestionsUpdateNotification {
                session_id: "s1".into(),
                suggestions: Vec::new(),
            }),
        ]
    }

    #[test]
    fn every_former_uniji_session_push_is_session_update() {
        for event in former_pushes() {
            assert_eq!(event.method(), "session/update", "{event:?}");
        }
    }

    #[test]
    fn each_former_push_round_trips_through_from_notification() {
        for event in former_pushes() {
            assert_eq!(round_trip(&event), event);
        }
    }

    #[test]
    fn a_sequenced_entry_carries_seq_in_meta_not_at_the_root() {
        let event = entry_event(8, agent_message());
        assert!(event.is_recorded());
        assert_eq!(event.topic(), Some(Topic::Session("s1".to_string())));
        assert_eq!(
            wire(&event, Some(41)),
            json!({"method": "session/update", "params": {
                "sessionId": "s1",
                "update": agent_message(),
                "_meta": {
                    "sh.uniji/seq": {"seq": 41, "topic": "session:s1"},
                    "sh.uniji/entry": {"id": 8, "op": "add", "turn": 1, "recordedAt": 1_758_870_005_000_u64, "updatedAt": 0}
                }
            }})
        );
    }

    #[test]
    fn an_append_encodes_as_its_items_chunk() {
        let event = append_event(
            &agent_message(),
            json!({"type": "text", "text": "here it is."}),
        );
        assert_eq!(
            wire(&event, Some(42)),
            json!({"method": "session/update", "params": {
                "sessionId": "s1",
                "update": {"sessionUpdate": "agent_message_chunk", "messageId": "msg_3",
                           "content": {"type": "text", "text": "here it is."}},
                "_meta": {
                    "sh.uniji/seq": {"seq": 42, "topic": "session:s1"},
                    "sh.uniji/entry": {"id": 8, "op": "append", "at": 1_758_870_005_123_u64}
                }
            }})
        );
        let terminal = append_event(
            &json!({"sessionUpdate": "terminal_update", "terminalId": "t1"}),
            json!("aGk="),
        );
        let params = &wire(&terminal, None)["params"];
        assert_eq!(
            params["update"],
            json!({"sessionUpdate": "terminal_output_chunk", "terminalId": "t1", "data": "aGk="})
        );
        assert_eq!(round_trip(&terminal), terminal);
    }

    #[test]
    fn a_patch_and_a_whole_entry_with_one_tag_decode_apart() {
        let patch = wire(&patch_event(), Some(43));
        assert_eq!(
            patch["params"]["_meta"]["sh.uniji/entry"],
            json!({"id": 3, "op": "patch", "at": 1_758_870_005_200_u64})
        );
        let Some(Ok(Event::TranscriptUpdate(decoded))) =
            Event::from_notification("session/update", patch["params"].clone())
        else {
            panic!("a patch decodes as an update");
        };
        assert_eq!(decoded.entry_id, 3);
        let mut whole = patch["params"].clone();
        whole["_meta"]["sh.uniji/entry"] = json!({"id": 3, "op": "add", "turn": 0, "updatedAt": 0});
        let Some(Ok(Event::TranscriptEntry(decoded))) =
            Event::from_notification("session/update", whole)
        else {
            panic!("a whole entry decodes as an entry");
        };
        assert_eq!(decoded.entry.id, 3);
    }

    #[test]
    fn an_unknown_op_and_an_unknown_chunk_are_unplaced() {
        for (op, tag) in [
            ("reorder", "agent_message"),
            ("reorder", "agent_message_chunk"),
            ("append", "agent_hologram_chunk"),
        ] {
            let params = json!({
                "sessionId": "s1",
                "update": {"sessionUpdate": tag, "messageId": "msg_3", "content": []},
                "_meta": {"sh.uniji/entry": {"id": 8, "op": op, "at": 1}}
            });
            assert!(
                Event::from_notification("session/update", params).is_none(),
                "{op} {tag}"
            );
        }
    }

    #[test]
    fn a_known_chunk_without_its_content_is_refused() {
        for update in [
            json!({"sessionUpdate": "agent_message_chunk", "messageId": "msg_3"}),
            json!({"sessionUpdate": "agent_message_chunk", "messageId": "msg_3", "content": null}),
        ] {
            let params = json!({
                "sessionId": "s1",
                "update": update,
                "_meta": {"sh.uniji/entry": {"id": 8, "op": "append", "at": 1}}
            });
            assert!(
                matches!(
                    Event::from_notification("session/update", params),
                    Some(Err(_))
                ),
                "{update}"
            );
        }
    }

    #[test]
    fn a_sequenced_list_event_carries_seq_in_meta_not_at_the_root() {
        let deleted = Event::SessionDeleted(SessionDeletedNotification {
            session_id: "s1".into(),
        });
        assert_eq!(
            wire(&deleted, Some(17)),
            json!({"method": "_sh.uniji/session/deleted", "params": {
                "sessionId": "s1",
                "_meta": {"sh.uniji/seq": {"seq": 17, "topic": "sessions"}}
            }})
        );
        assert_eq!(wire(&deleted, None)["params"], json!({"sessionId": "s1"}));
        for event in [
            deleted,
            Event::SessionChanged(SessionChangedNotification {
                session: a_summary(),
            }),
        ] {
            let frame = wire(&event, Some(17));
            let decoded = Event::from_notification(event.method(), frame["params"].clone());
            assert_eq!(decoded.expect("known").expect("decodes"), event);
        }
    }

    #[test]
    fn usage_carries_measured_at_in_the_updates_meta() {
        assert_eq!(
            wire(&usage_event(), None)["params"]["update"],
            json!({"sessionUpdate": "usage_update", "used": 41_200, "size": 200_000,
                   "_meta": {"sh.uniji/usage": {"measuredAt": 1_758_870_120_000_u64}}})
        );
    }

    #[test]
    fn a_session_update_uniji_cannot_place_is_unmodelled() {
        let bare_item = json!({"sessionId": "s1", "update": agent_message()});
        assert!(Event::from_notification("session/update", bare_item).is_none());
        let unheard = json!({"sessionId": "s1", "update": {"sessionUpdate": "hologram"}});
        assert!(Event::from_notification("session/update", unheard).is_none());
    }

    #[test]
    fn an_unsequenced_session_update_has_no_meta() {
        let state = Event::StateUpdate(StateUpdateNotification::turn_ended(
            "s1".into(),
            "end_turn".into(),
            None,
        ));
        let frame = wire(&state, None);
        assert_eq!(
            frame,
            json!({"method": "session/update", "params": {"sessionId": "s1",
                "update": {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"}}})
        );
        assert_eq!(round_trip(&state), state);
    }

    #[test]
    fn an_unknown_notification_method_is_tolerated() {
        assert!(Event::from_notification("readout_emitted", json!({})).is_none());
    }

    fn a_summary() -> SessionInfo {
        SessionInfo {
            id: "stub:1:s".to_string(),
            title: "Session 1".to_string(),
            cwd: None,
            updated_at: None,
            additional_directories: Vec::new(),
            archived: None,
            uniji: SessionInfoMeta {
                adapter: "default".to_string(),
                created_at: 0,
                state: Some(crate::session::SessionState::Idle),
                last_error: None,
                headline: None,
                capabilities: crate::session::SessionInfoCapabilities::default(),
                prompt_capabilities: Box::default(),
                archived_at: None,
                usage: None,
                account: None,
                settings: None,
                checkout: None,
                last_prompt_at: None,
                turn_started_at: None,
                agent_session_id: None,
                background: None,
                background_paused: None,
                unread_since: None,
                mark: crate::session::SessionMark::Unmarked,
                needs_user: None,
                unattended: false,
                parent: None,
                subagent: false,
            },
            extensions: serde_json::Map::new(),
        }
    }

    /// The session list's one event. It carries the whole summary so a client assigns
    /// rather than folds — the fold is what drifts, and it is paid for again by
    /// every client added later.
    #[test]
    fn session_changed_is_a_session_list_event_that_does_not_replay() {
        let event = Event::SessionChanged(SessionChangedNotification {
            session: a_summary(),
        });

        assert_eq!(event.method(), notification::SESSION_CHANGED);
        assert_eq!(event.topic(), Some(Topic::Sessions));
        assert!(
            !event.is_recorded(),
            "it describes the session now, not something the record stream holds"
        );
    }

    #[test]
    fn account_events_are_accounts_events_that_do_not_replay() {
        let account: crate::account::Account = serde_json::from_value(json!({
            "accountId": "example:3f1c2e7a", "provider": "example", "providerName": "Example",
            "agents": ["example-agent"],
            "login": null, "plan": null, "observedAt": 1,
            "report": {"status": "error", "message": "timed out"},
        }))
        .expect("an account");
        let update = Event::AccountChanged(AccountChangedNotification { account });
        let removed = Event::AccountRemoved(AccountRemovedNotification {
            account_id: "example:3f1c2e7a".to_string(),
        });

        for (event, method) in [
            (update, "_sh.uniji/account/changed"),
            (removed, "_sh.uniji/account/removed"),
        ] {
            assert_eq!(event.method(), method);
            assert_eq!(event.topic(), Some(Topic::Accounts));
            assert!(
                !event.is_recorded(),
                "account state is retained, not replayed"
            );
            assert_eq!(round_trip(&event), event);
        }
    }

    #[test]
    fn a_sign_in_change_is_sequenced_on_its_own_topic_and_does_not_replay() {
        let event = Event::AuthChanged(AgentAuthChangedNotification {
            agent: "agent-a".to_string(),
            state: crate::entry::v2::AuthState::Authenticated,
            accounts: None,
        });

        assert_eq!(event.method(), "_sh.uniji/auth/changed");
        assert_eq!(event.topic(), Some(Topic::Auth));
        assert!(!event.is_recorded(), "a reading is retained, not replayed");
        assert_eq!(round_trip(&event), event);
        let sent = serde_json::to_value(event.into_sequenced_envelope(Some(3)).expect("encodes"))
            .expect("encodes");
        assert_eq!(
            sent["params"],
            json!({"agent": "agent-a", "state": "authenticated",
                   "_meta": {"sh.uniji/seq": {"seq": 3, "topic": "auth"}}})
        );
    }

    #[test]
    fn a_backend_change_is_on_no_topic_and_does_not_replay() {
        let event = Event::BackendChanged(BackendChangedNotification {
            backend: AdvertisedBackend::new("relay", "Relay", "example"),
        });

        assert_eq!(event.method(), "_sh.uniji/backend/changed");
        assert_eq!(event.topic(), None, "every Uniji client gets it");
        assert!(!event.is_recorded());
        assert_eq!(round_trip(&event), event);
    }

    #[test]
    fn the_server_stopping_push_is_on_no_topic_and_does_not_replay() {
        let event = Event::ServerStopping(ServerStoppingNotification {});

        assert_eq!(event.method(), "_sh.uniji/server/stopping");
        assert_eq!(event.topic(), None, "every Uniji client gets it");
        assert!(!event.is_recorded());
        assert_eq!(round_trip(&event), event);
    }

    fn option(id: &str, name: &str, kind: v2::PermissionOptionKind) -> v2::PermissionOption {
        v2::PermissionOption::new(id, name, kind)
    }

    fn allow_once() -> v2::PermissionOption {
        option("allow", "Allow", v2::PermissionOptionKind::AllowOnce)
    }

    fn bare_request() -> PermissionRequestedNotification {
        PermissionRequestedNotification {
            session_id: "abc".to_string(),
            permission_id: "p1".to_string(),
            title: "Permission".to_string(),
            description: None,
            subject: None,
            options: vec![allow_once()],
            meta: None,
        }
    }

    /// Both notifications survive the notification round trip a client decodes
    /// them through.
    #[test]
    fn the_permission_notifications_round_trip() {
        for (event, method) in [
            (
                Event::PermissionRequested(bare_request()),
                "_sh.uniji/permission/requested",
            ),
            (
                Event::PermissionResolved(PermissionResolvedNotification {
                    session_id: "abc".to_string(),
                    permission_id: "p1".to_string(),
                    outcome: v2::RequestPermissionOutcome::Cancelled(
                        v2::CancelledPermissionOutcome::new(),
                    ),
                }),
                "_sh.uniji/permission/resolved",
            ),
        ] {
            assert_eq!(event.method(), method);
            let envelope = event
                .clone()
                .into_envelope()
                .expect("becomes a notification");
            let Envelope::Notification { method, params } = envelope else {
                panic!("an event is a notification, never a request");
            };
            let decoded = Event::from_notification(&method, params.expect("carries params"))
                .expect("method is known")
                .expect("params decode");
            assert_eq!(decoded, event);
        }
    }

    #[test]
    fn the_elicitation_notifications_round_trip() {
        for event in [
            Event::ElicitationRequested(ElicitationRequestedNotification {
                session_id: "abc".to_string(),
                elicitation_id: ElicitationId::new("elicitation-1"),
                tool_call_id: None,
                mode: RaisedMode::Form,
                message: "Which?".to_string(),
                requested_schema: ElicitationSchema::new(),
                url: None,
                deadline_at: None,
                meta: None,
            }),
            Event::ElicitationRequested(ElicitationRequestedNotification {
                session_id: "abc".to_string(),
                elicitation_id: ElicitationId::new("elicitation-2"),
                tool_call_id: None,
                mode: RaisedMode::Url,
                message: "Sign in".to_string(),
                requested_schema: ElicitationSchema::default(),
                url: Some("https://example.com/device".to_string()),
                deadline_at: None,
                meta: None,
            }),
            Event::ElicitationResolved(ElicitationResolvedNotification {
                session_id: "abc".to_string(),
                elicitation_id: ElicitationId::new("elicitation-1"),
                response: CreateElicitationResponse::new(
                    crate::elicitation::ElicitationAction::Decline,
                ),
            }),
        ] {
            let envelope = event.clone().into_envelope().expect("notification");
            let Envelope::Notification { method, params } = envelope else {
                panic!("an event is a notification, never a request");
            };
            let decoded = Event::from_notification(&method, params.expect("carries params"))
                .expect("method is known")
                .expect("params decode");
            assert_eq!(decoded, event);
            assert!(!decoded.is_recorded());
        }
    }

    /// A cancelled turn ends through the idle every turn ends through, so
    /// cancellation shows up only in the stop reason it carries.
    #[test]
    fn a_cancelled_turn_ends_through_the_ordinary_idle() {
        let event = Event::StateUpdate(StateUpdateNotification::turn_ended(
            "abc".to_string(),
            "cancelled".to_string(),
            None,
        ));
        assert_eq!(event.method(), notification::SESSION_UPDATE);
        assert_eq!(
            event.params().expect("serializes"),
            json!({"sessionId": "abc", "update": {
                "sessionUpdate": "state_update", "state": "idle", "stopReason": "cancelled",
            }}),
        );
    }

    #[test]
    fn session_deleted_is_a_session_list_event_that_does_not_replay() {
        let event = Event::SessionDeleted(SessionDeletedNotification {
            session_id: "s".to_string(),
        });
        assert_eq!(event.method(), notification::SESSION_DELETED);
        assert_eq!(event.topic(), Some(Topic::Sessions));
        assert!(!event.is_recorded());
        let Envelope::Notification { method, params } = event
            .clone()
            .into_envelope()
            .expect("becomes a notification")
        else {
            panic!("an event is a notification");
        };
        let decoded = Event::from_notification(&method, params.expect("carries params"))
            .expect("method is known")
            .expect("params decode");
        assert_eq!(decoded, event);
    }

    fn compact_command() -> v2::AvailableCommand {
        v2::AvailableCommand::Command(
            v2::Command::new("compact", "Summarise the conversation").input(
                v2::AvailableCommandInput::Text(v2::TextCommandInput::new("focus on")),
            ),
        )
    }

    #[test]
    fn an_available_commands_update_round_trips_with_flattened_keys() {
        let event = Event::SessionCommandsChanged(SessionCommandsChangedNotification {
            session_id: "s".to_string(),
            update: v2::AvailableCommandsUpdate::new(vec![compact_command()]),
        });
        assert_eq!(event.method(), notification::SESSION_UPDATE);
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert!(!event.is_recorded());
        let params = event.params().expect("encodes");
        assert_eq!(
            params,
            json!({
                "sessionId": "s",
                "update": {
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": [{
                        "type": "command",
                        "name": "compact",
                        "description": "Summarise the conversation",
                        "input": {"type": "text", "hint": "focus on"},
                    }],
                },
            })
        );
        assert_eq!(round_trip(&event), event);
    }

    #[test]
    fn a_notice_round_trips_beside_its_session_id_unsequenced() {
        let event = Event::SessionNotice(SessionNoticeNotification {
            session_id: "s".to_string(),
            notice: v2::Notice::new(v2::NoticeSeverity::Warning, "MCP server unavailable")
                .description("Continuing without it."),
        });
        assert_eq!(event.method(), notification::SESSION_UPDATE);
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert!(!event.is_recorded());
        assert_eq!(
            event.params().expect("encodes"),
            json!({
                "sessionId": "s",
                "update": {
                    "sessionUpdate": "notice",
                    "severity": "warning",
                    "title": "MCP server unavailable",
                    "description": "Continuing without it.",
                },
            })
        );
        assert_eq!(round_trip(&event), event);
    }

    #[test]
    fn a_plan_removed_round_trips_beside_its_session_id_unsequenced() {
        let event = Event::PlanRemoved(entry::PlanRemovedNotification {
            session_id: "s".to_string(),
            removed: v2::PlanRemoved::new("plan-mode"),
        });
        assert_eq!(event.method(), notification::SESSION_UPDATE);
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert!(!event.is_recorded());
        assert_eq!(
            wire(&event, None),
            json!({"method": "session/update", "params": {
                "sessionId": "s",
                "update": {"sessionUpdate": "plan_removed", "planId": "plan-mode"},
            }})
        );
        assert_eq!(round_trip(&event), event);
    }

    #[test]
    fn a_replay_complete_is_acps_bare_update_beside_its_session_id() {
        let event = Event::ReplayComplete(ReplayCompleteNotification {
            session_id: "s".to_string(),
        });
        assert_eq!(event.method(), notification::SESSION_UPDATE);
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert!(!event.is_recorded());
        assert_eq!(
            wire(&event, None),
            json!({"method": "session/update", "params": {
                "sessionId": "s",
                "update": {"sessionUpdate": "replay_complete"},
            }})
        );
        assert_eq!(round_trip(&event), event);
    }

    #[test]
    fn prompt_suggestions_round_trip_beside_their_session_id_unsequenced() {
        let event =
            Event::SessionPromptSuggestionsUpdate(SessionPromptSuggestionsUpdateNotification {
                session_id: "s".to_string(),
                suggestions: vec![PromptSuggestion::new(vec!["Run the tests".into()])],
            });
        assert_eq!(event.method(), "session/update");
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert!(!event.is_recorded());
        assert_eq!(
            event.params().expect("encodes"),
            json!({"sessionId": "s", "update": {
                "sessionUpdate": "prompt_suggestions_update",
                "suggestions": [{"prompt": [{"type": "text", "text": "Run the tests"}]}],
            }})
        );
        assert_eq!(round_trip(&event), event);
    }

    #[test]
    fn usage_changed_belongs_to_its_session_and_is_not_replayed() {
        let event = Event::SessionUsageChanged(SessionUsageChangedNotification {
            session_id: "s".to_string(),
            usage: SessionUsage {
                used: 1,
                size: 200_000,
                measured_at: 1,
                cost: None,
            },
        });
        assert_eq!(event.method(), notification::SESSION_UPDATE);
        assert_eq!(event.topic(), Some(Topic::Session("s".to_string())));
        assert!(!event.is_recorded());
        let Envelope::Notification { method, params } = event
            .clone()
            .into_envelope()
            .expect("becomes a notification")
        else {
            panic!("an event is a notification");
        };
        let decoded = Event::from_notification(&method, params.expect("carries params"))
            .expect("method is known")
            .expect("params decode");
        assert_eq!(decoded, event);
    }

    #[test]
    fn a_cursor_update_and_a_rewound_round_trip() {
        for (update, wire) in [
            (
                Event::CursorUpdate(CursorUpdateNotification {
                    session_id: "s".to_string(),
                    cursor: crate::session::prompt_cursor("m1", true, &[]),
                }),
                json!({
                    "sessionUpdate": "cursor_update", "cursorId": "before:m1",
                    "capabilities": {"fork": {}},
                    "anchor": {"type": "user_message", "messageId": "m1", "position": "before"},
                }),
            ),
            (
                Event::SessionRewound(SessionRewoundNotification {
                    session_id: "s".to_string(),
                    rewound: v2::SessionRewound::new("before:m1"),
                }),
                json!({"sessionUpdate": "session_rewound", "cursorId": "before:m1"}),
            ),
        ] {
            let params = update.params().expect("serializes");
            assert_eq!(params, json!({"sessionId": "s", "update": wire}));
            assert_eq!(update.topic(), Some(Topic::Session("s".to_string())));
            assert!(!update.is_recorded());
            let decoded = Event::from_notification(update.method(), params)
                .expect("known")
                .expect("decodes");
            assert_eq!(decoded, update);
        }
    }

    #[test]
    fn a_transcript_replaced_push_round_trips() {
        let decoded = Event::from_notification(
            "_sh.uniji/session/transcript_replaced",
            json!({"sessionId": "s"}),
        )
        .expect("method is known")
        .expect("params decode");
        assert_eq!(
            decoded,
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: "s".to_string(),
            })
        );
        assert_eq!(decoded.method(), notification::SESSION_TRANSCRIPT_REPLACED);
        assert_eq!(decoded.topic(), Some(Topic::Session("s".to_string())));
        assert!(!decoded.is_recorded());
    }
}
