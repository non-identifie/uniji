//! What a person typed or picked, read as the answer a property takes.

use agent_client_protocol_schema::v2::StringFormat;

use super::{
    ElicitationContentValue, ElicitationPropertySchema, MultiSelectPropertySchema,
    StringPropertySchema,
};

/// Why a property does not take an answer.
///
/// It never holds the answer, which may be a secret: [`Misfit::naming`] adds one that is not.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct Misfit {
    reason: String,
    names_the_answer: bool,
}

impl Misfit {
    fn of(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            names_the_answer: false,
        }
    }

    fn unlike(reason: impl Into<String>) -> Self {
        Self {
            names_the_answer: true,
            ..Self::of(reason)
        }
    }

    /// The reason with `answer` beside it, where that says more. Never for a secret.
    #[must_use]
    pub fn naming(&self, answer: &str) -> String {
        if self.names_the_answer {
            format!("{self}, not {answer}")
        } else {
            self.to_string()
        }
    }
}

/// `typed` as the answer `property` takes, within its bounds and its format. Whether a value is
/// one the property offers is [`choices`](super::choices)' to say, and [`read_picks`] reads the
/// answer to several choices.
///
/// # Errors
///
/// What the property takes instead.
pub fn read_answer(
    property: &ElicitationPropertySchema,
    typed: &str,
) -> Result<ElicitationContentValue, Misfit> {
    match property {
        ElicitationPropertySchema::String(string) => {
            fits(string, typed)?;
            Ok(ElicitationContentValue::from(typed.to_string()))
        }
        ElicitationPropertySchema::Number(number) => {
            let value = typed
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .ok_or_else(|| Misfit::unlike("takes a number"))?;
            within(value, number.minimum, number.maximum)?;
            Ok(ElicitationContentValue::Number(value))
        }
        ElicitationPropertySchema::Integer(integer) => {
            let value = typed
                .parse::<i64>()
                .map_err(|_| Misfit::unlike("takes a whole number"))?;
            within(value, integer.minimum, integer.maximum)?;
            Ok(ElicitationContentValue::Integer(value))
        }
        ElicitationPropertySchema::Boolean(_) => match typed.to_ascii_lowercase().as_str() {
            "true" | "yes" => Ok(ElicitationContentValue::Boolean(true)),
            "false" | "no" => Ok(ElicitationContentValue::Boolean(false)),
            _ => Err(Misfit::unlike("takes true or false")),
        },
        _ => Err(Misfit::of("is of a type this build cannot fill in")),
    }
}

/// `picked`, each a value `multi` offers, as its answer.
///
/// # Errors
///
/// How many choices it takes instead.
pub fn read_picks(
    multi: &MultiSelectPropertySchema,
    picked: Vec<String>,
) -> Result<ElicitationContentValue, Misfit> {
    let count = u64::try_from(picked.len()).unwrap_or(u64::MAX);
    if let Some(least) = multi.min_items.filter(|least| count < *least) {
        return Err(Misfit::of(format!("takes at least {least} choices")));
    }
    if let Some(most) = multi.max_items.filter(|most| count > *most) {
        return Err(Misfit::of(format!("takes at most {most} choices")));
    }
    Ok(ElicitationContentValue::StringArray(picked))
}

/// What a string of `format` is, in words; `None` for a format this build does not check.
#[must_use]
pub fn format_words(format: &StringFormat) -> Option<&'static str> {
    shape_of(format).map(|(words, _)| words)
}

fn within<T: Copy + PartialOrd + std::fmt::Display>(
    value: T,
    minimum: Option<T>,
    maximum: Option<T>,
) -> Result<(), Misfit> {
    if let Some(minimum) = minimum.filter(|minimum| value < *minimum) {
        return Err(Misfit::unlike(format!("takes at least {minimum}")));
    }
    if let Some(maximum) = maximum.filter(|maximum| value > *maximum) {
        return Err(Misfit::unlike(format!("takes at most {maximum}")));
    }
    Ok(())
}

fn fits(string: &StringPropertySchema, typed: &str) -> Result<(), Misfit> {
    let length = u32::try_from(typed.chars().count()).unwrap_or(u32::MAX);
    if let Some(least) = string.min_length.filter(|least| length < *least) {
        return Err(Misfit::of(format!("takes at least {least} characters")));
    }
    if let Some(most) = string.max_length.filter(|most| length > *most) {
        return Err(Misfit::of(format!("takes at most {most} characters")));
    }
    match string.format.as_ref().and_then(shape_of) {
        Some((words, is_one)) if !is_one(typed) => Err(Misfit::unlike(format!("takes {words}"))),
        _ => Ok(()),
    }
}

type Shape = (&'static str, fn(&str) -> bool);

fn shape_of(format: &StringFormat) -> Option<Shape> {
    Some(match format {
        StringFormat::Email => ("an email address", is_email),
        StringFormat::Uri => ("an absolute URI", is_uri),
        StringFormat::Date => ("a date such as 2027-02-15", is_date),
        StringFormat::DateTime => ("a time such as 2027-02-15T09:00:00Z", is_time),
        _ => return None,
    })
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

    fn property(schema: Value) -> ElicitationPropertySchema {
        serde_json::from_value(schema).expect("a property")
    }

    /// Each value a form refuses, what is said of it, and whether the value may be named beside it.
    #[test]
    fn a_value_out_of_bounds_or_shape_is_refused_and_never_repeated() {
        let number = json!({"type": "number", "minimum": 0.5, "maximum": 8.5});
        let count = json!({"type": "integer", "minimum": 2, "maximum": 8});
        let name = json!({"type": "string", "minLength": 3, "maxLength": 4});
        let of = |format: &str| json!({"type": "string", "format": format});
        let day = "takes a date such as 2027-02-15";
        let time = "takes a time such as 2027-02-15T09:00:00Z";
        for (schema, typed, reason, named) in [
            (&number, "0.25", "takes at least 0.5", true),
            (&number, "9.75", "takes at most 8.5", true),
            (&number, "nan", "takes a number", true),
            (&number, "inf", "takes a number", true),
            (&number, "many", "takes a number", true),
            (&count, "1", "takes at least 2", true),
            (&count, "9", "takes at most 8", true),
            (&count, "3.5", "takes a whole number", true),
            (&name, "zq", "takes at least 3 characters", false),
            (&name, "zqzqz", "takes at most 4 characters", false),
            (&of("email"), "zq", "takes an email address", true),
            (&of("uri"), "zq", "takes an absolute URI", true),
            (&of("date"), "2027-02-30", day, true),
            (&of("date-time"), "2027-02-15T09:00Z", time, true),
            (
                &json!({"type": "boolean"}),
                "zq",
                "takes true or false",
                true,
            ),
            (
                &json!({"type": "_later"}),
                "zq",
                "is of a type this build cannot fill in",
                false,
            ),
        ] {
            let refused = read_answer(&property(schema.clone()), typed).expect_err(typed);
            assert_eq!(refused.to_string(), reason, "{typed}");
            assert!(!format!("{refused:?}").contains(typed), "{refused:?}");
            let naming = if named {
                format!("{reason}, not {typed}")
            } else {
                reason.to_string()
            };
            assert_eq!(refused.naming(typed), naming);
        }
    }

    #[test]
    fn a_value_at_its_bounds_is_taken() {
        let number = json!({"type": "number", "minimum": 0.5, "maximum": 8.5});
        let count = json!({"type": "integer", "minimum": 2, "maximum": 8});
        let name = json!({"type": "string", "minLength": 2, "maxLength": 4});
        for (schema, typed, answer) in [
            (&number, "0.5", json!(0.5)),
            (&number, "8.5", json!(8.5)),
            (&count, "2", json!(2)),
            (&count, "8", json!(8)),
            (&name, "éé", json!("éé")),
            (&name, " ab ", json!(" ab ")),
            (&json!({"type": "boolean"}), "Yes", json!(true)),
        ] {
            let read = read_answer(&property(schema.clone()), typed).expect(typed);
            assert_eq!(serde_json::to_value(read).expect("encodes"), answer);
        }
    }

    #[test]
    fn too_few_or_too_many_choices_are_refused() {
        let ElicitationPropertySchema::Array(multi) = property(json!({
            "type": "array", "minItems": 2, "maxItems": 3,
            "items": {"type": "string", "enum": ["a", "b", "c", "d"]},
        })) else {
            panic!("several choices");
        };
        let picks = |values: &[&str]| {
            let picked = values.iter().map(ToString::to_string).collect();
            read_picks(&multi, picked).map_err(|refused| refused.to_string())
        };
        assert_eq!(picks(&["a"]), Err("takes at least 2 choices".to_string()));
        assert_eq!(
            picks(&["a", "b", "c", "d"]),
            Err("takes at most 3 choices".to_string())
        );
        assert!(picks(&["a", "b"]).is_ok());
    }
}
