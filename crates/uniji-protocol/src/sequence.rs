//! Sequence numbers and the topics they count on. The protocol specification's *Subscriptions* page
//! states the rules.

use std::borrow::Cow;

use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::meta::key;

/// A record's ordinal in the stream its topic counts, from 1. A snapshot names the last one it
/// reflects, so a client drops the events it already holds.
pub type Seq = u64;

/// Where a notification sits on its topic: the `sh.uniji/seq` of its `_meta`.
/// Absent on a live-only notification. The protocol specification's
/// *Subscriptions* page, § Sequence numbers, tables which carry it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SeqMeta {
    /// The record's ordinal on its topic.
    pub seq: Seq,
    /// The topic `seq` counts on.
    pub topic: String,
}

impl SeqMeta {
    /// Reads where a notification with these `params` sits on its topic; `None`
    /// for a live-only one.
    ///
    /// # Errors
    ///
    /// A stamp that is present but malformed, which is not a live-only notification.
    pub fn of(params: &Value) -> Result<Option<Self>, serde_json::Error> {
        params
            .get("_meta")
            .and_then(|meta| meta.get(key::SEQ))
            .map(Self::deserialize)
            .transpose()
    }
}

/// The `_meta` of a notification that can be sequenced and carries nothing else there.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SequencedMeta {
    /// Where the notification sits on its topic, when it is sequenced.
    #[serde(
        rename = "sh.uniji/seq",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub seq: Option<SeqMeta>,
}

/// A notification's params as they are sent: its own members, and where it sits on
/// its topic.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sequenced<P> {
    /// The notification's own params.
    #[serde(flatten)]
    pub params: P,
    /// Uniji's members, absent on a notification that carries none.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<SequencedMeta>,
}

impl<P> Sequenced<P> {
    /// `params` at `seq` on its topic, or live-only without one.
    #[must_use]
    pub fn new(params: P, seq: Option<SeqMeta>) -> Self {
        Self {
            params,
            meta: seq.map(|seq| SequencedMeta { seq: Some(seq) }),
        }
    }
}

impl<P: JsonSchema> JsonSchema for Sequenced<P> {
    fn schema_name() -> Cow<'static, str> {
        P::schema_name()
    }

    fn schema_id() -> Cow<'static, str> {
        format!("{}::Sequenced<{}>", module_path!(), P::schema_id()).into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let mut schema = P::json_schema(generator);
        let meta = generator.subschema_for::<SequencedMeta>();
        if let Some(properties) = schema
            .ensure_object()
            .entry("properties")
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
        {
            properties.insert(
                "_meta".to_string(),
                json!({
                    "anyOf": [meta, {"type": "null"}],
                    "description": "Uniji's members, absent on a notification that carries none.",
                }),
            );
        }
        schema
    }
}

/// What a subscription names, and what a [`Seq`] counts on: a string on the wire, `session:<id>`,
/// `sessions`, `accounts` or `auth`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Topic {
    /// One session's events, read whole with `_sh.uniji/session/open`.
    Session(String),
    /// The list of sessions: a row changed or a session was deleted, read whole with
    /// `session/list`.
    Sessions,
    /// Account usage, read whole with `_sh.uniji/account/list`. Received only by a connection that
    /// subscribed to it.
    Accounts,
    /// Agents' sign-in, read one agent at a time with `_sh.uniji/auth/status`. Received only by a
    /// connection that subscribed to it.
    Auth,
}

/// The `session:` prefix a session topic is spelled with.
const SESSION_PREFIX: &str = "session:";

/// How [`Topic::Sessions`] is spelled on the wire.
const SESSIONS: &str = "sessions";

const ACCOUNTS: &str = "accounts";

const AUTH: &str = "auth";

impl Topic {
    /// The session this topic names, if it names one.
    #[must_use]
    pub fn session_id(&self) -> Option<&str> {
        match self {
            Self::Session(id) => Some(id),
            Self::Sessions | Self::Accounts | Self::Auth => None,
        }
    }
}

impl std::fmt::Display for Topic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Session(id) => write!(f, "{SESSION_PREFIX}{id}"),
            Self::Sessions => f.write_str(SESSIONS),
            Self::Accounts => f.write_str(ACCOUNTS),
            Self::Auth => f.write_str(AUTH),
        }
    }
}

/// A topic string of none of [`Topic`]'s shapes, held so the refusal can name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownTopic(pub String);

impl std::fmt::Display for UnknownTopic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown topic `{}`", self.0)
    }
}

impl std::error::Error for UnknownTopic {}

impl std::str::FromStr for Topic {
    type Err = UnknownTopic;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        if raw == SESSIONS {
            return Ok(Self::Sessions);
        }
        if raw == ACCOUNTS {
            return Ok(Self::Accounts);
        }
        if raw == AUTH {
            return Ok(Self::Auth);
        }
        // A bare `session:` names no session: the *Subscriptions* page, § Topics, has it refused.
        match raw.strip_prefix(SESSION_PREFIX) {
            Some(id) if !id.is_empty() => Ok(Self::Session(id.to_string())),
            _ => Err(UnknownTopic(raw.to_string())),
        }
    }
}

impl Serialize for Topic {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Topic {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

impl schemars::JsonSchema for Topic {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Topic".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A stream a subscription names: `sessions`, `accounts`, `auth`, or `session:` followed by a non-empty session id.",
            "type": "string",
            "pattern": "^(sessions|accounts|auth|session:.+)$"
        })
    }
}

/// Name a stream to receive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeRequest {
    /// The stream to receive.
    pub topic: Topic,
}

/// What a subscription was given.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeResponse {
    /// The stream subscribed to, as the request named it.
    pub topic: Topic,
    /// The topic's current `seq`: the last one the server has assigned. Every event of the topic
    /// above it follows this reply.
    pub seq: Seq,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{SeqMeta, Topic, UnknownTopic};

    #[test]
    fn a_seq_is_read_from_meta_and_nowhere_else() {
        assert_eq!(
            SeqMeta::of(&json!({"_meta": {"sh.uniji/seq": {"seq": 17, "topic": "sessions"}}})).ok(),
            Some(Some(SeqMeta {
                seq: 17,
                topic: "sessions".to_string(),
            }))
        );
        assert_eq!(
            SeqMeta::of(&json!({"seq": 17, "topic": "sessions"})).ok(),
            Some(None)
        );
    }

    #[test]
    fn a_malformed_stamp_is_an_error_not_live_only() {
        for stamp in [
            json!({"seq": "17", "topic": "sessions"}),
            json!({"seq": 17}),
            json!(null),
        ] {
            assert!(
                SeqMeta::of(&json!({"_meta": {"sh.uniji/seq": stamp}})).is_err(),
                "{stamp}"
            );
        }
    }

    #[test]
    fn session_topics_round_trip_through_their_string() {
        let topic: Topic = "session:agent:1:abc".parse().expect("a session topic");
        assert_eq!(topic, Topic::Session("agent:1:abc".to_string()));
        assert_eq!(topic.to_string(), "session:agent:1:abc");
        assert_eq!(topic.session_id(), Some("agent:1:abc"));
    }

    /// A session id carries colons of its own (`<adapter>:<generation>:<acp>`),
    /// so the prefix is stripped once rather than split on.
    #[test]
    fn a_session_id_keeps_its_own_colons() {
        let topic: Topic = "session:a:b:c".parse().expect("a session topic");
        assert_eq!(topic.session_id(), Some("a:b:c"));
    }

    #[test]
    fn the_session_list_topic_round_trips() {
        let topic: Topic = "sessions".parse().expect("the session list topic");
        assert_eq!(topic, Topic::Sessions);
        assert_eq!(topic.to_string(), "sessions");
    }

    #[test]
    fn the_accounts_topic_round_trips() {
        let topic: Topic = "accounts".parse().expect("the accounts topic");
        assert_eq!(topic, Topic::Accounts);
        assert_eq!(topic.to_string(), "accounts");
        assert_eq!(topic.session_id(), None);
    }

    #[test]
    fn the_auth_topic_round_trips() {
        let topic: Topic = "auth".parse().expect("the auth topic");
        assert_eq!(topic, Topic::Auth);
        assert_eq!(topic.to_string(), "auth");
        assert_eq!(topic.session_id(), None);
    }

    #[test]
    fn an_unknown_topic_names_what_it_could_not_read() {
        assert_eq!(
            "readouts:usage".parse::<Topic>(),
            Err(UnknownTopic("readouts:usage".to_string()))
        );
        assert_eq!(
            "session:".parse::<Topic>(),
            Err(UnknownTopic("session:".to_string()))
        );
    }

    #[test]
    fn topics_serialize_as_their_string_form() {
        let json = serde_json::to_value(Topic::Session("abc".to_string())).expect("serializable");
        assert_eq!(json, serde_json::json!("session:abc"));
        let back: Topic = serde_json::from_value(json).expect("deserializable");
        assert_eq!(back, Topic::Session("abc".to_string()));
    }
}
