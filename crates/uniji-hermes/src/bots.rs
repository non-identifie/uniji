//! A profile's canonical chat as a session row.

use std::collections::HashMap;
use std::fmt::Write;
use std::hash::BuildHasher;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use crate::bot::Bot;
use crate::gateway::Gateway;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::translate::{self, Reading};

const AVATAR_PREFIX: &str = "uniji://media/bot-avatar/";
const CANONICAL_TITLE: &str = "Bot Chat";

/// Desktop's order: `apps/desktop/src/plugins/hermes-bots/labels.ts` `displayName`.
pub(crate) fn name(profile: &Value) -> String {
    let named = |value: &Value| {
        value
            .as_str()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(ToString::to_string)
    };
    named(&profile["ui_meta"]["hermes-bots"]["title"])
        .or_else(|| named(&profile["display_name"]))
        .unwrap_or_else(|| in_words(profile["name"].as_str().unwrap_or_default()))
}

fn in_words(profile: &str) -> String {
    if profile == "default" {
        return "Hermes".to_string();
    }
    profile
        .split(['-', '_'])
        .filter(|word| !word.is_empty())
        .map(|word| {
            let mut letters = word.chars();
            letters.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(letters).collect()
            })
        })
        .collect::<Vec<String>>()
        .join(" ")
}

/// One row per profile whose canonical chat exists; a retired chat has none, so no row.
pub(crate) fn rows<S: BuildHasher>(
    profiles: &Value,
    stamps: &HashMap<String, String, S>,
) -> Vec<Value> {
    profiles["profiles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|profile| {
            let mut row = profile
                .get("canonical_session")
                .filter(|chat| chat["id"].is_string())?
                .clone();
            row["title"] = json!(name(profile));
            row["bot_profile"] = profile["name"].clone();
            if let Some(name) = profile["name"]
                .as_str()
                .filter(|_| profile["has_avatar"] == true)
            {
                row["bot_avatar"] = json!(avatar_uri(name, stamps.get(name).map(String::as_str)));
            }
            row["bot_model"] = profile["model"].clone();
            if profile["is_default"] != true {
                row[crate::profiles::ROW_KEY] = profile["name"].clone();
            }
            Some(row)
        })
        .collect()
}

/// Hermes' identity for a bot's chat, read off a stored row: hidden and titled exactly so.
pub(crate) fn is_canonical(stored: &Value) -> bool {
    let hidden = match &stored["hidden"] {
        Value::Bool(hidden) => *hidden,
        other => other.as_u64() == Some(1),
    };
    hidden && stored["title"] == CANONICAL_TITLE
}

pub(crate) fn names_model(row: &Value) -> bool {
    row["bot_model"]
        .as_str()
        .is_some_and(|model| !model.is_empty())
}

/// Under the client's own `session/list` bound, which a listing also spends on the roster.
const DESCRIBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Each profile's model as `profiles.describe` last answered it, since `profiles.list` answers
/// an empty one for every profile but the default (Hermes `750c82d8c6`, measured).
#[derive(Default)]
pub(crate) struct DescribedModels(Mutex<HashMap<String, Value>>);

impl DescribedModels {
    /// A lookup that fails keeps the model last read; one answering no model clears it.
    pub(crate) async fn fill(&self, gateway: &Gateway, rows: &mut [Value]) {
        let unnamed: Vec<(usize, String)> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| !names_model(row))
            .filter_map(|(at, row)| Some((at, row["bot_profile"].as_str()?.to_string())))
            .collect();
        let answers = futures::future::join_all(unnamed.iter().map(|(_, profile)| {
            gateway.call_within(
                "profiles.describe",
                json!({"name": profile}),
                DESCRIBE_TIMEOUT,
            )
        }))
        .await;
        let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for ((at, profile), answer) in unnamed.into_iter().zip(answers) {
            if let Ok(described) = answer {
                let model = &described["model"]["default"];
                if model.as_str().is_some_and(|model| !model.is_empty()) {
                    known.insert(profile.clone(), model.clone());
                } else {
                    known.remove(&profile);
                }
            }
            if let Some(model) = known.get(&profile) {
                rows[at]["bot_model"] = model.clone();
            }
        }
    }
}

pub(crate) fn is_bot(row: &Value) -> bool {
    row["bot_profile"].is_string()
}

pub(crate) fn bot(row: &Value) -> Option<Bot> {
    row["bot_profile"].as_str()?;
    Some(Bot {
        avatar: row["bot_avatar"].as_str().map(ToString::to_string),
    })
}

/// Clients cache an avatar by uri, so the content's stamp is what makes a new image a new uri.
pub(crate) fn avatar_uri(profile: &str, stamp: Option<&str>) -> String {
    match stamp {
        Some(stamp) => format!("{AVATAR_PREFIX}{profile}?v={stamp}"),
        None => format!("{AVATAR_PREFIX}{profile}"),
    }
}

/// The profile an avatar uri names, whatever version it carries.
pub(crate) fn avatar_profile(uri: &str) -> Option<&str> {
    let named = uri.strip_prefix(AVATAR_PREFIX)?;
    let profile = named.split_once('?').map_or(named, |(profile, _)| profile);
    (!profile.is_empty()).then_some(profile)
}

pub(crate) fn avatar_stamp(data_url: &str) -> String {
    Sha256::digest(data_url.as_bytes())
        .iter()
        .take(6)
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// The latest row the transcript shows, read as the transcript reads it: a message or a reply,
/// or a delivery's job until its reply lands.
pub(crate) fn headline(rows: &[Value]) -> Option<String> {
    rows.iter()
        .map(translate::resumed)
        .filter(|row| row["active"] != 0)
        .filter_map(|row| {
            let at = row["row_id"].as_u64()?;
            Some((at, phrase(translate::reading(&row)?)?))
        })
        .max_by_key(|(at, _)| *at)
        .map(|(_, phrase)| phrase)
}

/// A thought or a tool call says nothing.
fn phrase(reading: Reading) -> Option<String> {
    let text = match reading {
        Reading::User {
            delivery: Some(name),
            ..
        } => return Some(name),
        Reading::User { text, .. }
        | Reading::Assistant {
            reply: Some(text), ..
        } => text,
        Reading::Assistant { reply: None, .. } | Reading::Tool => return None,
    };
    uniji_server::headline::first_line(&text).map(ToString::to_string)
}

/// A `data:` url's media type and base64 body.
pub(crate) fn data_url(url: &str) -> Option<(&str, &str)> {
    url.strip_prefix("data:")?.split_once(";base64,")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_avatar_uri_names_its_profile_whatever_its_version() {
        let stamp = avatar_stamp("data:image/png;base64,iVBOR");
        let uri = avatar_uri("marcel", Some(&stamp));
        assert_eq!(uri, format!("uniji://media/bot-avatar/marcel?v={stamp}"));
        assert_eq!(avatar_profile(&uri), Some("marcel"));
        assert_eq!(
            avatar_profile("uniji://media/bot-avatar/marcel"),
            Some("marcel")
        );
        assert_eq!(avatar_profile("uniji://media/bot-avatar/?v=1"), None);
    }

    #[test]
    fn the_stamp_follows_the_bytes() {
        let first = avatar_stamp("data:image/png;base64,iVBOR");
        assert_eq!(first, avatar_stamp("data:image/png;base64,iVBOR"));
        assert_ne!(first, avatar_stamp("data:image/png;base64,R0lGO"));
        assert_eq!(first.len(), 12);
    }

    #[test]
    fn the_headline_skips_a_model_switch_marker_and_rows_without_text() {
        let marker = "[System: The active model for this chat has changed to claude-opus-5-5.]";
        let rows = [
            json!({"id": 1, "role": "user", "content": "hello"}),
            json!({"id": 2, "role": "assistant", "content": "Everything checks out."}),
            json!({"id": 3, "role": "tool", "content": ""}),
            json!({"id": 4, "role": "user", "display_kind": "model_switch", "content": marker}),
        ];
        assert_eq!(headline(&rows).as_deref(), Some("Everything checks out."));
        assert_eq!(headline(&rows[3..]), None);
    }

    #[test]
    fn a_delivery_reads_as_its_job_until_its_reply_lands() {
        let delivery = json!({
            "id": 1,
            "role": "user",
            "display_kind": "internal_notification",
            "content": "[Cronjob \"Morning digest\" output \u{2014} scheduled job.]\n\nout",
        });
        let reply = json!({"id": 2, "role": "assistant", "content": "All quiet overnight."});
        assert_eq!(
            headline(std::slice::from_ref(&delivery)).as_deref(),
            Some("Morning digest")
        );
        assert_eq!(
            headline(&[delivery, reply]).as_deref(),
            Some("All quiet overnight.")
        );
    }

    #[test]
    fn a_long_message_is_sent_whole() {
        let long = "word ".repeat(40);
        let rows = [json!({"id": 1, "role": "assistant", "content": long})];
        assert_eq!(headline(&rows).as_deref(), Some(long.trim()));
    }

    mod agrees_with_the_transcript {
        use super::*;
        use crate::translate::{STEER_CLOSE, STEER_OPEN, Translated, history};
        use agent_client_protocol::v1::schema::{ContentBlock, SessionUpdate};
        use proptest::prelude::*;

        fn stored(kind: u8, n: u64) -> Value {
            let row = match kind {
                0 => json!({"role": "user", "display_kind": "steer",
                    "content": format!("{STEER_OPEN}\nsteer {n}\n{STEER_CLOSE}")}),
                1 => json!({"role": "user", "display_kind": "internal_notification",
                    "content": format!("[Cronjob \"job {n}\" output \u{2014} scheduled job.]\n\noutput {n}")}),
                2 => json!({"role": "user", "display_kind": "model_switch",
                    "content": "[System: The active model for this chat has changed to claude-opus-5-5.]"}),
                3 => {
                    json!({"role": "user", "display_kind": "hidden", "content": format!("goal {n}")})
                }
                4 => json!({"role": "user", "content": format!("[System: recovered turn {n}]")}),
                5 => json!({"role": "user", "content": format!("prompt {n}")}),
                6 => json!({"role": "assistant", "content": format!("reply {n}"),
                    "reasoning": format!("thought {n}")}),
                _ => json!({"role": "tool", "content": "", "name": "terminal"}),
            };
            let mut row = row;
            row["id"] = json!(n);
            row
        }

        /// Each message the folded transcript shows, and each delivery's job name.
        fn shown(rows: &[Value]) -> Vec<String> {
            let resumed: Vec<Value> = rows.iter().map(translate::resumed).collect();
            history(&resumed, 0, &Value::Null, "s1", false)
                .into_iter()
                .flat_map(|(_, item)| match item {
                    Translated::User { text, delivery, .. } => {
                        delivery.into_iter().chain([text]).collect()
                    }
                    Translated::Update(notification) => match notification.update {
                        SessionUpdate::AgentMessageChunk(chunk) => match chunk.content {
                            ContentBlock::Text(text) => vec![text.text],
                            _ => vec![],
                        },
                        _ => vec![],
                    },
                    _ => vec![],
                })
                .collect()
        }

        proptest! {
            #[test]
            fn every_headline_is_something_the_transcript_shows(
                kinds in prop::collection::vec(0u8..8, 0..8)
            ) {
                let rows: Vec<Value> = kinds
                    .iter()
                    .zip(1..)
                    .map(|(kind, n)| stored(*kind, n))
                    .collect();
                let shown = shown(&rows);
                match headline(&rows) {
                    Some(headline) => prop_assert!(
                        shown.contains(&headline),
                        "{headline:?} is not among {shown:?}"
                    ),
                    None => prop_assert!(shown.is_empty(), "nothing read off {shown:?}"),
                }
            }
        }
    }
}
