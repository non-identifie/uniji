//! A Hermes profile as a Uniji agent.

use serde_json::Value;
use uniji_protocol::initialize::{AdvertisedAgent, Icon};

use crate::list::ADAPTER;

/// What a row of a named profile carries; a default profile's row carries none.
pub(crate) const ROW_KEY: &str = "uniji_profile";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Profile {
    pub name: String,
    pub is_default: bool,
    pub label: String,
    pub has_avatar: bool,
    pub avatar_stamp: Option<String>,
}

impl Profile {
    /// The default profile keeps the id stored sessions were made under.
    pub(crate) fn agent_id(&self) -> String {
        if self.is_default {
            ADAPTER.to_string()
        } else {
            agent_for(&self.name)
        }
    }

    pub(crate) fn param(&self) -> Option<&str> {
        (!self.is_default).then_some(self.name.as_str())
    }

    fn advertised(&self) -> AdvertisedAgent {
        let mut adapter = AdvertisedAgent::new(self.agent_id(), ADAPTER);
        adapter.label = Some(self.label.clone());
        if self.has_avatar {
            let src = uniji_server::bot::avatar_uri(&self.name, self.avatar_stamp.as_deref());
            adapter.icons = vec![Icon::new(src)];
        }
        adapter
    }
}

pub(crate) fn agent_for(profile: &str) -> String {
    format!("{ADAPTER}:{profile}")
}

pub(crate) fn agent_of(row: &Value) -> String {
    row_profile(row).map_or_else(|| ADAPTER.to_string(), agent_for)
}

pub(crate) fn row_profile(row: &Value) -> Option<&str> {
    row[ROW_KEY].as_str()
}

/// `profiles.list`'s rows; a host whose answer names no default still serves one.
pub(crate) fn read(answer: &Value) -> Vec<Profile> {
    let mut profiles: Vec<Profile> = answer["profiles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let name = row["name"].as_str().filter(|name| !name.is_empty())?;
            let is_default = row["is_default"] == true;
            Some(Profile {
                name: name.to_string(),
                is_default,
                label: label(row, name, is_default),
                has_avatar: row["has_avatar"] == true,
                avatar_stamp: None,
            })
        })
        .collect();
    if !profiles.iter().any(|profile| profile.is_default) {
        profiles.insert(0, fallback());
    }
    profiles
}

fn label(row: &Value, name: &str, is_default: bool) -> String {
    match row["display_name"].as_str().map(str::trim) {
        Some(display) if !display.is_empty() => display.to_string(),
        _ if is_default => "Hermes".to_string(),
        _ => name.to_string(),
    }
}

pub(crate) fn fallback() -> Profile {
    Profile {
        name: "default".to_string(),
        is_default: true,
        label: "Hermes".to_string(),
        has_avatar: false,
        avatar_stamp: None,
    }
}

pub(crate) fn advertised(profiles: &[Profile]) -> Vec<AdvertisedAgent> {
    profiles.iter().map(Profile::advertised).collect()
}

pub(crate) fn resolve<'a>(profiles: &'a [Profile], agent: &str) -> Option<&'a Profile> {
    profiles.iter().find(|profile| profile.agent_id() == agent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_host_with_only_default_advertises_hermes() {
        let profiles = read(&json!({"profiles": [{"name": "default", "is_default": true}]}));
        let advertised = advertised(&profiles);
        assert_eq!(advertised.len(), 1);
        assert_eq!(advertised[0].name, "hermes");
        assert_eq!(advertised[0].label.as_deref(), Some("Hermes"));
        assert_eq!(advertised[0].command, "hermes");
    }

    #[test]
    fn a_named_profile_reads_its_display_name_or_else_its_name() {
        let profiles = read(&json!({"profiles": [
            {"name": "default", "is_default": true, "display_name": ""},
            {"name": "ops", "is_default": false, "display_name": "Operations"},
            {"name": "work-bot", "is_default": false},
        ]}));
        let names: Vec<(String, String)> = profiles
            .iter()
            .map(|profile| (profile.agent_id(), profile.label.clone()))
            .collect();
        assert_eq!(
            names,
            [
                ("hermes".into(), "Hermes".into()),
                ("hermes:ops".into(), "Operations".into()),
                ("hermes:work-bot".into(), "work-bot".into()),
            ]
        );
    }

    #[test]
    fn a_profile_with_an_avatar_advertises_the_uri_its_bot_row_carries() {
        let profiles = read(&json!({"profiles": [
            {"name": "default", "is_default": true, "has_avatar": true},
            {"name": "marcel", "is_default": false, "has_avatar": true},
            {"name": "ops", "is_default": false, "has_avatar": false},
        ]}));
        let icons: Vec<Vec<Icon>> = advertised(&profiles)
            .into_iter()
            .map(|adapter| adapter.icons)
            .collect();
        assert_eq!(
            icons,
            [
                vec![Icon::new("uniji://media/bot-avatar/default")],
                vec![Icon::new("uniji://media/bot-avatar/marcel")],
                vec![],
            ]
        );
    }

    #[test]
    fn an_unreadable_roster_still_serves_the_default() {
        assert_eq!(read(&Value::Null), vec![fallback()]);
    }

    #[test]
    fn a_row_reports_the_agent_of_its_profile() {
        assert_eq!(agent_of(&json!({"id": "a"})), "hermes");
        assert_eq!(agent_of(&json!({"id": "a", ROW_KEY: "ops"})), "hermes:ops");
    }
}
