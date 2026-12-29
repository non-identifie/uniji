//! A question's form, filled in from `<FIELD>=<VALUE>` pairs.

use uniji_protocol::elicitation::{
    ElicitationContentValue, ElicitationPropertySchema, ElicitationSchema, MultiSelectItems,
    MultiSelectPropertySchema, StringPropertySchema, free_text_for, in_order,
};
use uniji_protocol::entry::v2::StringFormat;
use uniji_server::elicitation::is_secret;

/// Why a secret is not taken as an argument, which the shell's history and `ps` both show.
pub(super) const SECRET: &str =
    "a secret, which this does not take: answer in the Uniji app or the terminal client";

/// A value a field offers.
pub(super) struct Choice<'a> {
    pub(super) value: &'a str,
    pub(super) title: &'a str,
    pub(super) description: Option<&'a str>,
}

impl<'a> Choice<'a> {
    fn plain(value: &'a String) -> Self {
        Self {
            value,
            title: value,
            description: None,
        }
    }

    fn titled(option: &'a uniji_protocol::elicitation::EnumOption) -> Self {
        Self {
            value: &option.value,
            title: &option.title,
            description: option.description.as_deref(),
        }
    }
}

/// The values `property` picks from; `None` when it takes a typed one.
pub(super) fn choices(property: &ElicitationPropertySchema) -> Option<Vec<Choice<'_>>> {
    match property {
        ElicitationPropertySchema::String(string) => string_choices(string),
        ElicitationPropertySchema::Array(multi) => Some(item_choices(multi)),
        _ => None,
    }
}

fn string_choices(string: &StringPropertySchema) -> Option<Vec<Choice<'_>>> {
    if let Some(titled) = &string.one_of {
        return Some(titled.iter().map(Choice::titled).collect());
    }
    let values = string.enum_values.as_ref()?;
    Some(values.iter().map(Choice::plain).collect())
}

fn item_choices(multi: &MultiSelectPropertySchema) -> Vec<Choice<'_>> {
    match &multi.items {
        MultiSelectItems::Titled(titled) => titled.options.iter().map(Choice::titled).collect(),
        MultiSelectItems::String(plain) => plain.values.iter().map(Choice::plain).collect(),
        _ => Vec::new(),
    }
}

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
            if is_secret(property) {
                return Err(format!("--field {key}: is {SECRET}"));
            }
            let value =
                value_of(property, &typed).map_err(|why| format!("--field {key}: {why}"))?;
            content.push((key.to_string(), value));
        }
    }
    match unanswered(schema, &content) {
        Some(missing) if schema.properties.get(missing).is_some_and(is_secret) => {
            Err(format!("--field {missing}: the form requires {SECRET}"))
        }
        Some(missing) => Err(format!("--field {missing}: the form requires a value")),
        None => Ok(content),
    }
}

/// The first required field with no value, its own typed companion counting as one.
fn unanswered<'a>(
    schema: &'a ElicitationSchema,
    content: &[(String, ElicitationContentValue)],
) -> Option<&'a str> {
    let given = |key: &str| content.iter().any(|(field, _)| field == key);
    let required = schema.required.as_deref().unwrap_or_default();
    in_order(schema)
        .into_iter()
        .map(|(key, _)| key)
        .filter(|key| required.iter().any(|required| required == key))
        .find(|key| {
            let typed_instead = schema
                .properties
                .iter()
                .any(|(own, property)| free_text_for(property) == Some(*key) && given(own));
            !given(key) && !typed_instead
        })
}

fn value_of(
    property: &ElicitationPropertySchema,
    typed: &[&str],
) -> Result<ElicitationContentValue, String> {
    if let ElicitationPropertySchema::Array(multi) = property {
        return picks(multi, typed);
    }
    let [typed] = typed else {
        return Err("takes one value".to_string());
    };
    match property {
        ElicitationPropertySchema::String(string) => match string_choices(string) {
            Some(choices) => text(string, &pick(&choices, typed)?),
            None => text(string, typed),
        }
        .map(ElicitationContentValue::from),
        ElicitationPropertySchema::Number(number) => {
            let value = typed
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .ok_or_else(|| format!("takes a number, not {typed}"))?;
            within(value, number.minimum, number.maximum)?;
            Ok(ElicitationContentValue::Number(value))
        }
        ElicitationPropertySchema::Integer(integer) => {
            let value = typed
                .parse::<i64>()
                .map_err(|_| format!("takes a whole number, not {typed}"))?;
            within(value, integer.minimum, integer.maximum)?;
            Ok(ElicitationContentValue::Integer(value))
        }
        ElicitationPropertySchema::Boolean(_) => match typed.to_ascii_lowercase().as_str() {
            "true" | "yes" => Ok(ElicitationContentValue::Boolean(true)),
            "false" | "no" => Ok(ElicitationContentValue::Boolean(false)),
            _ => Err(format!("takes true or false, not {typed}")),
        },
        _ => Err("is of a type this build cannot fill in".to_string()),
    }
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

fn picks(
    multi: &MultiSelectPropertySchema,
    typed: &[&str],
) -> Result<ElicitationContentValue, String> {
    let choices = item_choices(multi);
    let mut picked = Vec::new();
    for typed in typed {
        let value = pick(&choices, typed)?;
        if !picked.contains(&value) {
            picked.push(value);
        }
    }
    let count = u64::try_from(picked.len()).unwrap_or(u64::MAX);
    if let Some(least) = multi.min_items.filter(|least| count < *least) {
        return Err(format!("takes at least {least} choices"));
    }
    if let Some(most) = multi.max_items.filter(|most| count > *most) {
        return Err(format!("takes at most {most} choices"));
    }
    Ok(ElicitationContentValue::StringArray(picked))
}

fn within<T: Copy + PartialOrd + std::fmt::Display>(
    value: T,
    minimum: Option<T>,
    maximum: Option<T>,
) -> Result<(), String> {
    if let Some(minimum) = minimum.filter(|minimum| value < *minimum) {
        return Err(format!("takes at least {minimum}, not {value}"));
    }
    if let Some(maximum) = maximum.filter(|maximum| value > *maximum) {
        return Err(format!("takes at most {maximum}, not {value}"));
    }
    Ok(())
}

fn text(string: &StringPropertySchema, typed: &str) -> Result<String, String> {
    let length = u32::try_from(typed.chars().count()).unwrap_or(u32::MAX);
    if let Some(least) = string.min_length.filter(|least| length < *least) {
        return Err(format!("takes at least {least} characters"));
    }
    if let Some(most) = string.max_length.filter(|most| length > *most) {
        return Err(format!("takes at most {most} characters"));
    }
    match string.format.as_ref().and_then(shape_of) {
        Some(shape) if !(shape.fits)(typed) => Err(format!("takes {}, not {typed}", shape.named)),
        _ => Ok(typed.to_string()),
    }
}

/// What a format asks for, in words, and whether a value fits it.
pub(super) struct Shape {
    pub(super) named: &'static str,
    fits: fn(&str) -> bool,
}

/// The shape `format` asks for; `None` for one this build does not check.
pub(super) fn shape_of(format: &StringFormat) -> Option<Shape> {
    let (named, fits): (_, fn(&str) -> bool) = match format {
        StringFormat::Email => ("an email address", is_email),
        StringFormat::Uri => ("an absolute URI", is_uri),
        StringFormat::Date => ("a date such as 2027-02-15", is_date),
        StringFormat::DateTime => ("a time such as 2027-02-15T09:00:00Z", is_time),
        _ => return None,
    };
    Some(Shape { named, fits })
}

fn is_date(typed: &str) -> bool {
    typed.len() == "2027-02-15".len()
        && jiff::fmt::strtime::parse("%Y-%m-%d", typed).is_ok_and(|read| read.to_date().is_ok())
}

/// RFC 3339's `date-time`, a narrower form than jiff reads.
fn is_time(typed: &str) -> bool {
    let Some((date, time)) = typed.split_once(['T', 't']) else {
        return false;
    };
    let clock = time.strip_suffix(['Z', 'z']).or_else(|| {
        let (clock, offset) = time.split_at_checked(time.len().checked_sub("+00:00".len())?)?;
        let digits = offset.strip_prefix(['+', '-'])?;
        is_clock(digits, 2).then_some(clock)
    });
    let Some(clock) = clock else { return false };
    let (seconds, fraction) = clock.split_once('.').unwrap_or((clock, "0"));
    is_date(date)
        && is_clock(seconds, 3)
        && !fraction.is_empty()
        && fraction.bytes().all(|c| c.is_ascii_digit())
        && typed.parse::<jiff::Timestamp>().is_ok()
}

/// `parts` numbers of two digits, colons between them.
fn is_clock(typed: &str, parts: usize) -> bool {
    typed.split(':').count() == parts
        && typed
            .split(':')
            .all(|part| part.len() == 2 && part.bytes().all(|c| c.is_ascii_digit()))
}

/// RFC 5321's unquoted form: dotted atoms, `@`, then a host name.
fn is_email(typed: &str) -> bool {
    let is_atom = |atom: &str| {
        !atom.is_empty()
            && atom
                .chars()
                .all(|c| c.is_alphanumeric() || "!#$%&'*+-/=?^_`{|}~".contains(c))
    };
    let is_label = |label: &str| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label.chars().all(|c| c.is_alphanumeric() || c == '-')
    };
    typed.split_once('@').is_some_and(|(local, domain)| {
        local.split('.').all(is_atom) && domain.split('.').all(is_label)
    })
}

/// RFC 3986's absolute form, by its characters and escapes; an `http` one names a host.
fn is_uri(typed: &str) -> bool {
    let Some((scheme, rest)) = typed.split_once(':') else {
        return false;
    };
    let names_a_scheme = scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    let is_web = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
    let names_a_host = rest
        .strip_prefix("//")
        .is_some_and(|rest| !rest.is_empty() && !rest.starts_with(['/', '?', '#', ':']));
    let mut pieces = rest.split('%');
    let allowed = |piece: &str| {
        piece
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-._~:/?#[]@!$&'()*+,;=".contains(c))
    };
    names_a_scheme
        && !rest.is_empty()
        && (!is_web || names_a_host)
        && pieces.next().is_some_and(allowed)
        && pieces.all(|piece| {
            let escaped = piece.as_bytes().get(..2);
            escaped.is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit)) && allowed(piece)
        })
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
    fn a_required_field_is_answered_by_a_pick_or_by_its_typed_companion() {
        let refused = fill(&[("ok", "true")]).expect_err("store is required");
        assert_eq!(refused, "--field store: the form requires a value");
        assert_eq!(
            fill(&[("store_other", "DuckDB")]),
            Ok(json!({"store_other": "DuckDB"}))
        );
    }
}
