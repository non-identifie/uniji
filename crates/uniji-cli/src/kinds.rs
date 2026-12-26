//! Which server kinds a build connects to: the ones it registers, and a refusal for the rest.

use anyhow::{Result, bail};
use clap::builder::{PossibleValue, TypedValueParser};
use uniji_config::BackendKind;

use crate::server_kind::ServerKind;

/// `--kind`'s parser: any well-spelled kind parses, so a refusal can name it, but only
/// the offered ones are listed.
#[derive(Clone)]
pub(crate) struct KindParser(Vec<&'static str>);

pub(crate) fn parser(offered: &[&'static str]) -> KindParser {
    KindParser(offered.to_vec())
}

impl TypedValueParser for KindParser {
    type Value = BackendKind;

    fn parse_ref(
        &self,
        command: &clap::Command,
        arg: Option<&clap::Arg>,
        value: &std::ffi::OsStr,
    ) -> Result<BackendKind, clap::Error> {
        let text = clap::builder::StringValueParser::new().parse_ref(command, arg, value)?;
        text.parse()
            .map_err(|error| clap::Error::raw(clap::error::ErrorKind::InvalidValue, error))
    }

    fn possible_values(&self) -> Option<Box<dyn Iterator<Item = PossibleValue> + '_>> {
        Some(Box::new(
            self.0.iter().map(|&kind| PossibleValue::new(kind)),
        ))
    }
}

/// The registration of `kind`.
///
/// # Errors
///
/// When the build registers no such kind.
pub(crate) fn registered<'a>(
    kind: &BackendKind,
    kinds: &'a [ServerKind],
) -> Result<&'a ServerKind> {
    if let Some(registered) = kinds
        .iter()
        .find(|registered| registered.name == kind.as_str())
    {
        return Ok(registered);
    }
    bail!(
        "this uniji connects to {} servers only, not {kind}",
        listed(&crate::server_kind::names(kinds))
    )
}

/// `offered` as prose: `uniji, ahp and ssh`.
pub(crate) fn listed(offered: &[BackendKind]) -> String {
    match offered.split_last() {
        Some((last, [])) => last.as_str().to_string(),
        Some((last, rest)) => format!("{} and {last}", spelled(rest, ", ")),
        None => String::new(),
    }
}

pub(crate) fn spelled(offered: &[BackendKind], separator: &str) -> String {
    offered
        .iter()
        .map(BackendKind::as_str)
        .collect::<Vec<_>>()
        .join(separator)
}

/// `schema` with the `BackendKind` definition naming the offered kinds. Its pattern stays:
/// `server list` and `config check` print a declared kind this build does not connect to.
pub(crate) fn name_offered(
    mut schema: schemars::Schema,
    offered: &[BackendKind],
) -> schemars::Schema {
    let kind = schema
        .as_object_mut()
        .and_then(|root| root.get_mut("$defs"))
        .and_then(|defs| defs.get_mut("ServerKind"))
        .and_then(serde_json::Value::as_object_mut);
    if let Some(kind) = kind {
        kind.insert(
            "description".into(),
            format!(
                "What answers at a server's address. This build connects to {}; any other \
                 kind is declared but not connected to.",
                listed(offered)
            )
            .into(),
        );
    }
    schema
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_core_build_offers_uniji_ahp_and_ssh() {
        let names = crate::server_kind::names(&crate::server_kind::every(&[]));
        assert_eq!(
            names,
            [
                BackendKind::UNIJI,
                BackendKind::named("ahp"),
                BackendKind::SSH
            ]
        );
    }

    #[test]
    fn a_kind_left_out_is_refused_naming_the_kinds_offered() {
        let core = crate::server_kind::every(&[]);
        registered(&BackendKind::SSH, &core).unwrap();
        let other = BackendKind::named("gopher");
        let refused = registered(&other, &core).unwrap_err().to_string();
        assert_eq!(
            refused,
            "this uniji connects to uniji, ahp and ssh servers only, not gopher"
        );
        let more = crate::server_kind::every(&[ServerKind {
            name: "gopher",
            ..ServerKind::uniji()
        }]);
        assert_eq!(registered(&other, &more).unwrap().name, "gopher");
    }

    #[test]
    fn the_schema_names_the_offered_kinds_and_accepts_any_other() {
        let schema = name_offered(
            schemars::schema_for!(uniji_config::UserConfig),
            &[BackendKind::UNIJI, BackendKind::SSH],
        );
        let kind = &schema.as_value()["$defs"]["ServerKind"];
        assert!(kind["enum"].is_null(), "{kind}");
        assert_eq!(kind["pattern"], "^[a-z0-9-]+$");
        let description = kind["description"].as_str().expect("described");
        assert!(description.contains("uniji and ssh"), "{description}");
    }
}
