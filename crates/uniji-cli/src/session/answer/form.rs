//! A question's form, filled in from `<FIELD>=<VALUE>` pairs.

use uniji_protocol::elicitation::{
    Choice, ElicitationContentValue, ElicitationPropertySchema, ElicitationSchema, choices,
    in_order, read_answer, read_picks, unanswered,
};
use uniji_server::elicitation::is_secret;

/// Why a secret is not taken as an argument, which the shell's history and `ps` both show.
pub(super) const SECRET: &str =
    "a secret, which this does not take: answer in the Uniji app or the terminal client";

/// The form's content from `fields`, a field given twice holding both values.
///
/// # Errors
///
/// What the form does not take, naming the field.
pub(super) fn filled(
    schema: &ElicitationSchema,
    fields: &[(String, String)],
) -> Result<Vec<(String, ElicitationContentValue)>, String> {
    if let Some((unknown, _)) = fields
        .iter()
        .find(|(field, _)| !schema.properties.contains_key(field))
    {
        let asked: Vec<&str> = in_order(schema).into_iter().map(|(key, _)| key).collect();
        let asked = if asked.is_empty() {
            "none".to_string()
        } else {
            asked.join(", ")
        };
        return Err(format!(
            "--field {unknown}: the form has no such field, only {asked}"
        ));
    }
    let mut content = Vec::new();
    for (key, property) in in_order(schema) {
        let typed: Vec<&str> = fields
            .iter()
            .filter(|(field, _)| field == key)
            .map(|(_, value)| value.as_str())
            .collect();
        if !typed.is_empty() {
            if is_secret(schema, key) {
                return Err(format!("--field {key}: is {SECRET}"));
            }
            let value =
                value_of(property, &typed).map_err(|why| format!("--field {key}: {why}"))?;
            content.push((key.to_string(), value));
        }
    }
    let given = |key: &str| content.iter().any(|(field, _)| field == key);
    let missing = unanswered(schema, given).next();
    match missing {
        Some(missing) if is_secret(schema, missing) => {
            Err(format!("--field {missing}: the form requires {SECRET}"))
        }
        Some(missing) => Err(format!("--field {missing}: the form requires a value")),
        None => Ok(content),
    }
}

fn value_of(
    property: &ElicitationPropertySchema,
    typed: &[&str],
) -> Result<ElicitationContentValue, String> {
    if let ElicitationPropertySchema::Array(multi) = property {
        let choices = choices(property).unwrap_or_default();
        return read_picks(multi, picks(&choices, typed)?).map_err(|refused| refused.to_string());
    }
    let [typed] = typed else {
        return Err("takes one value".to_string());
    };
    let answer = match choices(property) {
        Some(choices) => pick(&choices, typed)?,
        None => (*typed).to_string(),
    };
    read_answer(property, &answer).map_err(|refused| refused.naming(&answer))
}

/// A choice by its value, or by its title when one choice alone carries it.
fn pick(choices: &[Choice<'_>], typed: &str) -> Result<String, String> {
    if let Some(choice) = choices.iter().find(|choice| choice.value == typed) {
        return Ok(choice.value.to_string());
    }
    let titled: Vec<&Choice<'_>> = choices
        .iter()
        .filter(|choice| choice.title.eq_ignore_ascii_case(typed))
        .collect();
    if let [choice] = titled.as_slice() {
        return Ok(choice.value.to_string());
    }
    let offered: Vec<String> = choices
        .iter()
        .map(|choice| {
            if choice.title == choice.value {
                choice.value.to_string()
            } else {
                format!("{} ({})", choice.value, choice.title)
            }
        })
        .collect();
    let offered = offered.join(", ");
    Err(if titled.is_empty() {
        format!("offers no {typed}, only {offered}")
    } else {
        format!("several choices are titled {typed}; give one's value, of {offered}")
    })
}

fn picks(choices: &[Choice<'_>], typed: &[&str]) -> Result<Vec<String>, String> {
    let mut picked = Vec::new();
    for typed in typed {
        let value = pick(choices, typed)?;
        if !picked.contains(&value) {
            picked.push(value);
        }
    }
    Ok(picked)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn form() -> ElicitationSchema {
        serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "store": {"type": "string", "oneOf": [
                    {"const": "pg", "title": "Postgres"}, {"const": "lite", "title": "SQLite"}]},
                "store_other": {"type": "string",
                    "_meta": {"sh.uniji/property": {"freeTextFor": "store"}}},
                "targets": {"type": "array", "maxItems": 2, "items": {"anyOf": [
                    {"const": "ios", "title": "iOS"}, {"const": "mac", "title": "macOS"},
                    {"const": "web", "title": "Web"}]}},
                "ratio": {"type": "number", "minimum": 0.5},
                "count": {"type": "integer", "maximum": 8},
                "ok": {"type": "boolean"},
                "name": {"type": "string", "minLength": 2, "maxLength": 4},
                "mail": {"type": "string", "format": "email"},
                "page": {"type": "string", "format": "uri"},
                "day": {"type": "string", "format": "date"},
                "at": {"type": "string", "format": "date-time"},
                "tag": {"type": "string", "maxLength": 3, "enum": ["old", "older"]},
                "token": {"type": "string", "maxLength": 3,
                    "_meta": {"codex": {"isSecret": true}}},
            },
            "required": ["store"],
        }))
        .expect("a form")
    }

    fn fill(fields: &[(&str, &str)]) -> Result<Value, String> {
        let fields: Vec<(String, String)> = fields
            .iter()
            .map(|(field, value)| ((*field).to_string(), (*value).to_string()))
            .collect();
        let content = filled(&form(), &fields)?;
        Ok(content
            .into_iter()
            .map(|(key, value)| (key, serde_json::to_value(value).expect("encodes")))
            .collect::<serde_json::Map<_, _>>()
            .into())
    }

    #[test]
    fn each_value_takes_its_fields_type() {
        let content = fill(&[
            ("store", "postgres"),
            ("targets", "mac"),
            ("targets", "iOS"),
            ("ratio", "1.5"),
            ("count", "3"),
            ("ok", "yes"),
            ("name", "abc"),
            ("mail", "a@b.c"),
            ("page", "https://example.com/x"),
            ("day", "2027-02-15"),
            ("at", "2027-02-15T09:00:00Z"),
        ])
        .expect("fits");
        assert_eq!(
            content,
            json!({
                "store": "pg", "targets": ["mac", "ios"], "ratio": 1.5, "count": 3, "ok": true,
                "name": "abc", "mail": "a@b.c", "page": "https://example.com/x",
                "day": "2027-02-15", "at": "2027-02-15T09:00:00Z",
            })
        );
    }

    #[test]
    fn a_value_the_form_does_not_allow_is_refused_naming_its_field() {
        for (field, value) in [
            ("store", "Oracle"),
            ("targets", "tv"),
            ("ratio", "0.1"),
            ("ratio", "NaN"),
            ("count", "9"),
            ("count", "1.5"),
            ("ok", "maybe"),
            ("name", "a"),
            ("name", "abcde"),
            ("mail", "nobody"),
            ("mail", "a@@example.com"),
            ("mail", "a@example..com"),
            ("mail", "a b@example.com"),
            ("page", "example.com"),
            ("page", "https://example.com/%GG"),
            ("page", "https://example.com/%4"),
            ("page", "https://"),
            ("page", "https://example.com/a b"),
            ("day", "2027-02-30"),
            ("day", "2027-2-3"),
            ("at", "tomorrow"),
            ("at", "2027-02-15 09:00:00Z"),
            ("at", "2027-02-15T09:00Z"),
            ("at", "2027-02-15T09:00:00"),
            ("tag", "older"),
            ("nope", "x"),
        ] {
            let refused = fill(&[("store_other", "x"), (field, value)]).expect_err(value);
            assert!(
                refused.starts_with(&format!("--field {field}: ")),
                "{refused}"
            );
        }
        let refused = fill(&[("store", "pg"), ("store", "lite")]).expect_err("twice");
        assert_eq!(refused, "--field store: takes one value");
        let refused = fill(&[
            ("store", "pg"),
            ("targets", "ios"),
            ("targets", "mac"),
            ("targets", "web"),
        ])
        .expect_err("too many");
        assert_eq!(refused, "--field targets: takes at most 2 choices");
    }

    #[test]
    fn a_well_formed_value_of_each_format_is_taken() {
        for (field, value) in [
            ("mail", "first.last+tag@mail.example.com"),
            ("page", "https://[::1]:8080/a%20b?q=1#top"),
            ("page", "mailto:a@b.c"),
            ("page", "file:///tmp/x"),
            ("at", "2027-02-15T09:00:00.25+02:00"),
            ("tag", "old"),
        ] {
            let content = fill(&[("store", "pg"), (field, value)]).expect(value);
            assert_eq!(content[field], value);
        }
    }

    #[test]
    fn a_secret_is_refused_without_repeating_it() {
        let refused = fill(&[("store", "pg"), ("token", "hunter2")]).expect_err("a secret");
        assert_eq!(refused, format!("--field token: is {SECRET}"));

        let mut form = form();
        form.required = Some(vec!["token".to_string()]);
        let refused = filled(&form, &[]).expect_err("it is required");
        assert_eq!(
            refused,
            format!("--field token: the form requires {SECRET}")
        );
    }

    #[test]
    fn the_typed_answer_of_a_secret_choice_is_refused_without_repeating_it() {
        let schema: ElicitationSchema = serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "key": {"type": "string", "enum": ["none"],
                    "_meta": {"codex": {"isSecret": true}}},
                "key_note": {"type": "string",
                    "_meta": {"sh.uniji/property": {"freeTextFor": "key"}}},
            },
        }))
        .expect("a form");
        let typed = [("key_note".to_string(), "hunter2".to_string())];
        assert_eq!(
            filled(&schema, &typed).expect_err("a secret"),
            format!("--field key_note: is {SECRET}")
        );
    }

    #[test]
    fn a_required_field_is_answered_by_a_pick_or_by_its_typed_companion() {
        let refused = fill(&[("ok", "true")]).expect_err("store is required");
        assert_eq!(refused, "--field store: the form requires a value");
        assert_eq!(
            fill(&[("store_other", "DuckDB")]),
            Ok(json!({"store_other": "DuckDB"}))
        );
    }
}
