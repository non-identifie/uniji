//! What a `session/prompt` may carry, and the upload URIs a server mints for
//! it. The protocol specification's *Prompt turn* page states the rules.

pub use agent_client_protocol_schema::v2::{
    AudioContent, BlobResourceContents, CancelSessionNotification, CancelTerminalRequest,
    CancelTerminalResponse, CancelToolCallRequest, CancelToolCallResponse, ContentBlock,
    EmbeddedResource, EmbeddedResourceResource, IdempotencyKey, ImageContent,
    PromptAudioCapabilities, PromptCapabilities, PromptEmbeddedContextCapabilities,
    PromptImageCapabilities, PromptRequest, PromptResponse, PromptSkillCapabilities,
    PromptSkillInlineCapabilities, ResourceLink, SkillReference, TextContent, TextResourceContents,
};

use std::path::{Path, PathBuf};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::RpcError;
use crate::entry::v2;
use crate::session::SessionId;

const UPLOAD_URI_PREFIX: &str = "uniji://upload/";
const MEDIA_URI_PREFIX: &str = "uniji://media/";
/// Ends before the path's own leading `/`, so the URI reads `uniji://file/Users/…`.
const FILE_URI_PREFIX: &str = "uniji://file";

/// Everything but `/` and the RFC 3986 unreserved characters.
const FILE_PATH: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'/')
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Why a prompt is refused, or `Ok` when every block is one the session's
/// capabilities grant. `text` and `resource_link` need none, as in ACP; a
/// `skill` block also obeys the position rule.
///
/// # Errors
///
/// `INVALID_PARAMS` for an empty prompt; the unsupported-content refusal for
/// the first block the capabilities do not grant.
pub fn check_prompt(
    prompt: &[ContentBlock],
    capabilities: &PromptCapabilities,
) -> Result<(), RpcError> {
    if prompt.is_empty() {
        return Err(RpcError::invalid_params(
            "a prompt needs at least one content block",
        ));
    }
    for (position, block) in prompt.iter().enumerate() {
        let (granted, described, kind) = match block {
            ContentBlock::Text(_) | ContentBlock::ResourceLink(_) => continue,
            ContentBlock::Skill(_) => match &capabilities.skill {
                None => (false, "a skill", Some("skill")),
                Some(skill) if skill.inline.is_none() && position > 0 => (
                    false,
                    "a skill after the prompt's first block",
                    Some("skill"),
                ),
                Some(_) => continue,
            },
            ContentBlock::Image(_) => (capabilities.image.is_some(), "an image", Some("image")),
            ContentBlock::Audio(_) => (capabilities.audio.is_some(), "audio", Some("audio")),
            ContentBlock::Resource(_) => (
                capabilities.embedded_context.is_some(),
                "an embedded resource",
                Some("resource"),
            ),
            _ => (false, "an unknown content block", None),
        };
        if !granted {
            return Err(RpcError::unsupported_content(
                format!("this session's agent does not accept {described}"),
                kind,
                None,
                None,
            ));
        }
    }
    Ok(())
}

/// The `uniji://upload/` URI a server mints for the upload `id`.
#[must_use]
pub fn upload_uri(id: &str) -> String {
    format!("{UPLOAD_URI_PREFIX}{id}")
}

/// The upload id a `uniji://upload/` URI names, `None` for any other URI.
#[must_use]
pub fn upload_id(uri: &str) -> Option<&str> {
    uri.strip_prefix(UPLOAD_URI_PREFIX)
        .filter(|id| !id.is_empty())
}

/// The `uniji://media/` URI a server mints for the stored media `id`.
#[must_use]
pub fn media_uri(id: &str) -> String {
    format!("{MEDIA_URI_PREFIX}{id}")
}

/// The media id a `uniji://media/` URI names, `None` for any other URI.
#[must_use]
pub fn media_id(uri: &str) -> Option<&str> {
    uri.strip_prefix(MEDIA_URI_PREFIX)
        .filter(|id| !id.is_empty())
}

/// The `uniji://file/` URI that reads `path` in a browsable root, the path
/// percent-encoded as in a URI path.
#[must_use]
pub fn file_uri(path: &Path) -> String {
    format!(
        "{FILE_URI_PREFIX}{}",
        utf8_percent_encode(&path.to_string_lossy(), FILE_PATH)
    )
}

/// The absolute path a `uniji://file/` URI names, `None` for any other URI or a
/// path that is not UTF-8 once decoded.
#[must_use]
pub fn file_path(uri: &str) -> Option<PathBuf> {
    let encoded = uri.strip_prefix(FILE_URI_PREFIX)?;
    let path = PathBuf::from(percent_decode_str(encoded).decode_utf8().ok()?.as_ref());
    path.is_absolute().then_some(path)
}

/// Uniji's helpers on ACP's `session/prompt` request.
pub trait PromptRequestExt {
    /// A prompt of one text block.
    #[must_use]
    fn text(session_id: impl Into<v2::SessionId>, text: impl Into<String>) -> Self;

    /// What the user `message` entry records: the text blocks, joined by blank lines.
    #[must_use]
    fn text_of(&self) -> String;

    /// The same prompt, steered into the running turn.
    #[must_use]
    fn steering(self) -> Self;

    /// Where the prompt asks to go while a turn runs.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` for a delivery this build does not know.
    fn delivery(&self) -> Result<Option<PromptDelivery>, RpcError>;
}

impl PromptRequestExt for PromptRequest {
    fn text(session_id: impl Into<v2::SessionId>, text: impl Into<String>) -> Self {
        Self::new(session_id, vec![ContentBlock::from(text.into())])
    }

    fn text_of(&self) -> String {
        let texts: Vec<&str> = self
            .prompt
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect();
        texts.join("\n\n")
    }

    fn steering(mut self) -> Self {
        crate::meta::update(
            &mut self.meta,
            crate::meta::key::PROMPT,
            |held: &mut PromptMeta| held.delivery = Some(PromptDelivery::Steer),
        );
        self
    }

    fn delivery(&self) -> Result<Option<PromptDelivery>, RpcError> {
        let Some(held) = self
            .meta
            .as_ref()
            .and_then(|meta| meta.get(crate::meta::key::PROMPT))
        else {
            return Ok(None);
        };
        serde_json::from_value::<PromptMeta>(held.clone())
            .map(|held| held.delivery)
            .map_err(|error| {
                RpcError::invalid_params(format!(
                    "_meta[\"{}\"]: {error}",
                    crate::meta::key::PROMPT
                ))
            })
    }
}

/// Uniji's members of a `session/prompt`, under `_meta["sh.uniji/prompt"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PromptMeta {
    /// Where the prompt goes while a turn runs. Absent queues it behind that turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<PromptDelivery>,
    /// The session the prompt is sent from. One that does not decode names none.
    #[serde(
        default,
        deserialize_with = "crate::tool_call::readable",
        skip_serializing_if = "Option::is_none"
    )]
    pub sender: Option<PromptSender>,
}

/// The session a prompt names as its sender: an id alone, since a server vouches for the rest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PromptSender {
    /// A server that keeps senders refuses one it does not list.
    pub session_id: SessionId,
}

/// Where a prompt goes while a turn runs. The server acts on it, so one it does not know is
/// refused, as ACP's prompt delivery RFD has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum PromptDelivery {
    /// Into the running turn, or into the next one ahead of every queued prompt.
    Steer,
}

/// Names the session a prompt is sent from, under `_meta["sh.uniji/prompt"].sender`.
pub fn name_sender(meta: &mut Option<crate::initialize::Meta>, session_id: SessionId) {
    crate::meta::update(meta, crate::meta::key::PROMPT, |held: &mut PromptMeta| {
        held.sender = Some(PromptSender { session_id });
    });
}

/// The session a prompt names as its sender, when it names a readable one.
#[must_use]
pub fn named_sender(meta: Option<&crate::initialize::Meta>) -> Option<SessionId> {
    let sender = crate::meta::member(meta, crate::meta::key::PROMPT, "sender")?;
    serde_json::from_value::<PromptSender>(sender.clone())
        .ok()
        .map(|sender| sender.session_id)
}

/// An agent's ACP `notice` beside its session's id, relayed live and never
/// recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionNoticeNotification {
    /// The session the notice is about.
    pub session_id: SessionId,
    /// ACP's notice, unchanged, flattened beside the id.
    #[serde(flatten)]
    pub notice: v2::Notice,
}

/// A prompt the agent expects to be sent next: ACP's draft type.
pub use agent_client_protocol_schema::v2::PromptSuggestion;

/// ACP's draft `prompt_suggestions_update` beside its session's id: the prompts
/// the agent predicts a person sends next, live and never recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionPromptSuggestionsUpdateNotification {
    /// The session the suggestions are for.
    pub session_id: SessionId,
    /// Empty clears what a client holds.
    pub suggestions: Vec<PromptSuggestion>,
}

/// The stop reason of a turn that fails, carried with ACP's `error` object.
pub const STOP_ERROR: &str = "error";

/// The stop reason of a turn a client cancelled, and of one a restart cut off.
pub const STOP_CANCELLED: &str = "cancelled";

/// A session's foreground state, as ACP v2's `state_update` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
// Other crates map every state exhaustively, so a new state must break them.
#[allow(clippy::exhaustive_enums)]
pub enum TurnState {
    /// A turn is running.
    Running,
    /// The turn waits on a permission or an elicitation.
    RequiresAction,
    /// No foreground work is left; with a stop reason, a turn ended.
    Idle,
}

/// ACP v2's `state_update` beside its session's id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StateUpdateNotification {
    /// The session whose state moved.
    pub session_id: SessionId,
    /// The state it moved to.
    pub state: TurnState,
    /// ACP's stop reason, on the `idle` that ends a turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    /// ACP's `error` object, present when `stopReason` is `error`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl StateUpdateNotification {
    /// The `idle` that ends a turn, carrying its stop reason.
    #[must_use]
    pub fn turn_ended(session_id: SessionId, stop_reason: String, error: Option<RpcError>) -> Self {
        Self {
            session_id,
            state: TurnState::Idle,
            stop_reason: Some(stop_reason),
            error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(image: bool) -> PromptCapabilities {
        PromptCapabilities::new().image(image.then(PromptImageCapabilities::new))
    }

    fn image() -> ContentBlock {
        ContentBlock::Image(ImageContent::new("AAAA", "image/webp"))
    }

    #[test]
    fn an_empty_prompt_is_refused() {
        assert!(check_prompt(&[], &caps(true)).is_err());
    }

    #[test]
    fn an_image_needs_the_image_capability() {
        let refused = check_prompt(&[image()], &caps(false)).expect_err("not granted");
        assert_eq!(refused.reason(), Some("unsupportedContent"));
        assert_eq!(refused.data.expect("data")["kind"], "image");
        assert!(check_prompt(&[image()], &caps(true)).is_ok());
    }

    #[test]
    fn text_and_resource_links_need_no_capability() {
        let prompt = [
            ContentBlock::from("look at this"),
            ContentBlock::ResourceLink(ResourceLink::new("a.pdf", upload_uri("1"))),
        ];
        assert!(check_prompt(&prompt, &PromptCapabilities::default()).is_ok());
    }

    #[test]
    fn audio_and_embedded_resources_need_theirs() {
        let audio = ContentBlock::Audio(AudioContent::new("AAAA", "audio/wav"));
        let resource = ContentBlock::Resource(EmbeddedResource::new(
            EmbeddedResourceResource::TextResourceContents(TextResourceContents::new(
                "fn main() {}",
                "file:///src/main.rs",
            )),
        ));
        let none = PromptCapabilities::default();
        assert!(check_prompt(std::slice::from_ref(&audio), &none).is_err());
        assert!(check_prompt(std::slice::from_ref(&resource), &none).is_err());
        assert!(
            check_prompt(
                &[audio],
                &PromptCapabilities::new().audio(PromptAudioCapabilities::new())
            )
            .is_ok()
        );
        assert!(
            check_prompt(
                &[resource],
                &PromptCapabilities::new()
                    .embedded_context(PromptEmbeddedContextCapabilities::new())
            )
            .is_ok()
        );
    }

    fn skill() -> ContentBlock {
        ContentBlock::Skill(SkillReference::new("review"))
    }

    fn skill_caps(inline: bool) -> PromptCapabilities {
        PromptCapabilities::new().skill(
            PromptSkillCapabilities::new().inline(inline.then(PromptSkillInlineCapabilities::new)),
        )
    }

    #[test]
    fn a_skill_needs_the_skill_capability() {
        let refused =
            check_prompt(&[skill()], &PromptCapabilities::default()).expect_err("not granted");
        assert_eq!(refused.reason(), Some("unsupportedContent"));
        assert_eq!(refused.data.expect("data")["kind"], "skill");
    }

    #[test]
    fn without_inline_one_skill_may_come_first() {
        let first = [skill(), ContentBlock::from("the diff")];
        assert!(check_prompt(&first, &skill_caps(false)).is_ok());

        let second = [ContentBlock::from("the diff"), skill()];
        let refused = check_prompt(&second, &skill_caps(false)).expect_err("not first");
        assert_eq!(refused.data.expect("data")["kind"], "skill");

        assert!(check_prompt(&[skill(), skill()], &skill_caps(false)).is_err());
    }

    #[test]
    fn inline_takes_skills_at_any_position() {
        let prompt = [ContentBlock::from("first"), skill(), skill()];
        assert!(check_prompt(&prompt, &skill_caps(true)).is_ok());
    }

    #[test]
    fn media_uris_round_trip_and_reject_others() {
        assert_eq!(media_id(&media_uri("m1")), Some("m1"));
        assert_eq!(media_id(&upload_uri("m1")), None);
        assert_eq!(media_id("uniji://media/"), None);
    }

    #[test]
    fn file_uris_round_trip_a_path_percent_encoded() {
        let path = std::path::Path::new("/Users/demo/My Notes/100% #1 é.md");
        let uri = file_uri(path);
        assert_eq!(
            uri,
            "uniji://file/Users/demo/My%20Notes/100%25%20%231%20%C3%A9.md"
        );
        assert_eq!(file_path(&uri), Some(path.to_path_buf()));
    }

    #[test]
    fn file_uris_reject_what_is_not_an_absolute_path() {
        assert_eq!(file_path(&media_uri("m1")), None);
        assert_eq!(file_path("file:///tmp/a"), None);
        assert_eq!(file_path("uniji://file"), None);
        assert_eq!(file_path("uniji://filed/etc/passwd"), None);
        assert_eq!(file_path("uniji://file/%FF"), None);
    }

    #[test]
    fn upload_uris_round_trip_and_reject_others() {
        assert_eq!(upload_id(&upload_uri("u1")), Some("u1"));
        assert_eq!(upload_id("file:///tmp/a"), None);
        assert_eq!(upload_id("uniji://upload/"), None);
    }
}

#[cfg(test)]
mod prompts_and_steering {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_named_sender_rides_under_the_prompt_key() {
        let mut meta = None;
        name_sender(&mut meta, "a-parent".to_string());
        assert_eq!(
            serde_json::Value::Object(meta.clone().expect("a meta")),
            json!({"sh.uniji/prompt": {"sender": {"sessionId": "a-parent"}}})
        );
        assert_eq!(named_sender(meta.as_ref()).as_deref(), Some("a-parent"));
    }

    #[test]
    fn a_prompt_naming_no_sender_reads_none() {
        assert_eq!(named_sender(None), None);
        let unreadable = json!({"sh.uniji/prompt": {"sender": 3}});
        assert_eq!(named_sender(unreadable.as_object()), None);
    }

    #[test]
    fn an_unreadable_sender_leaves_the_delivery_readable() {
        let mut steer = PromptRequest::text("s1", "and the tests").steering();
        let meta = steer.meta.as_mut().expect("a meta");
        meta["sh.uniji/prompt"]["sender"] = json!(3);
        assert_eq!(named_sender(steer.meta.as_ref()), None);
        assert_eq!(steer.delivery(), Ok(Some(PromptDelivery::Steer)));
    }

    #[test]
    fn a_steer_is_named_under_the_prompt_key() {
        let steer = PromptRequest::text("s1", "and the tests").steering();
        assert_eq!(
            serde_json::to_value(&steer).expect("serializes"),
            json!({
                "sessionId": "s1",
                "prompt": [{"type": "text", "text": "and the tests"}],
                "_meta": {"sh.uniji/prompt": {"delivery": "steer"}},
            })
        );
        assert_eq!(steer.delivery(), Ok(Some(PromptDelivery::Steer)));
    }

    #[test]
    fn a_steer_keeps_the_sender_it_names() {
        let mut steer = PromptRequest::text("s1", "and the tests").steering();
        name_sender(&mut steer.meta, "a-parent".to_string());
        assert_eq!(
            named_sender(steer.meta.as_ref()).as_deref(),
            Some("a-parent")
        );
        assert_eq!(steer.delivery(), Ok(Some(PromptDelivery::Steer)));
    }

    #[test]
    fn a_null_or_absent_delivery_names_none() {
        for meta in [
            json!({}),
            json!({"sh.uniji/prompt": {}}),
            json!({"sh.uniji/prompt": {"delivery": null}}),
        ] {
            let prompt: PromptRequest =
                serde_json::from_value(json!({"sessionId": "s1", "prompt": [], "_meta": meta}))
                    .expect("decodes");
            assert_eq!(prompt.delivery(), Ok(None), "{meta}");
        }
        assert_eq!(PromptRequest::text("s1", "hi").delivery(), Ok(None));
    }

    #[test]
    fn a_delivery_that_does_not_decode_is_invalid_params() {
        for delivery in [json!("queue"), json!("now"), json!(3), json!({})] {
            let prompt: PromptRequest = serde_json::from_value(json!({
                "sessionId": "s1",
                "prompt": [],
                "_meta": {"sh.uniji/prompt": {"delivery": delivery}},
            }))
            .expect("decodes");
            let refused = prompt.delivery().expect_err("refused");
            assert_eq!(
                refused.code,
                crate::error_code::INVALID_PARAMS,
                "{delivery}"
            );
        }
        let prompt: PromptRequest = serde_json::from_value(json!({
            "sessionId": "s1", "prompt": [], "_meta": {"sh.uniji/prompt": "steer"},
        }))
        .expect("decodes");
        assert!(prompt.delivery().is_err());
    }

    #[test]
    fn prompt_accepted_carries_the_message_id() {
        let result = serde_json::to_value(PromptResponse::new("msg-3")).expect("serializes");
        assert_eq!(result, json!({"messageId": "msg-3"}));
        assert!(serde_json::from_value::<PromptResponse>(json!({})).is_err());
    }

    #[test]
    fn text_of_joins_text_blocks_and_skips_the_rest() {
        let params = PromptRequest::new(
            "s1",
            vec![
                ContentBlock::from("a"),
                ContentBlock::Image(ImageContent::new("AAAA", "image/webp")),
                ContentBlock::from("b"),
            ],
        );
        assert_eq!(params.text_of(), "a\n\nb");
    }

    #[test]
    fn an_empty_prompt_still_decodes() {
        let request: PromptRequest =
            serde_json::from_value(json!({"sessionId": "s", "prompt": []})).expect("decodes");
        assert_eq!(request.prompt, Vec::new());
    }

    #[test]
    fn a_resource_link_keeps_its_icons_through_a_prompt() {
        let prompt = json!([{
            "type": "resource_link",
            "name": "a.pdf",
            "uri": "uniji://upload/1",
            "icons": [{"src": "https://example.com/pdf.png", "mimeType": "image/png"}]
        }]);
        let params = json!({"sessionId": "s1", "prompt": prompt});

        let decoded: PromptRequest = serde_json::from_value(params.clone()).expect("decodes");
        let ContentBlock::ResourceLink(link) = &decoded.prompt[0] else {
            panic!("a resource_link");
        };
        assert_eq!(link.icons.as_ref().map(Vec::len), Some(1));
        assert_eq!(serde_json::to_value(&decoded).expect("encodes"), params);
    }
}
