//! How a backend's model choices are read, whichever backend lists them.

use std::collections::BTreeMap;

use uniji_protocol::session_options::{
    SessionConfigSelectGroup, SessionConfigSelectOption, SessionConfigSelectOptions,
};

pub(crate) const CURRENT: &str = "current";
pub(crate) const OLDER: &str = "older";

fn is_version(segment: &str) -> bool {
    segment.starts_with(|c: char| c.is_ascii_digit())
}

/// Reads `claude-<family>-<version>` and `gpt-<version>-<family>`; a `[1m]`
/// variant shares its base model's family and version.
#[must_use]
pub fn family_and_version(id: &str) -> Option<(String, Vec<u32>)> {
    let base = id.split_once('[').map_or(id, |(base, _)| base);
    let mut segments = base.split('-');
    let vendor = segments
        .next()
        .filter(|vendor| !vendor.is_empty() && !is_version(vendor))?;
    let (version, family): (Vec<&str>, Vec<&str>) = segments.partition(|s| is_version(s));
    let version = parse_version(&version)?;
    Some((format!("{vendor}-{}", family.join("-")), version))
}

fn parse_version(segments: &[&str]) -> Option<Vec<u32>> {
    let version: Vec<u32> = segments
        .iter()
        .flat_map(|segment| segment.split(['.', 'p']))
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    (!version.is_empty()).then_some(version)
}

/// An alias such as claude-acp's `opus` names its version only in its label,
/// `Opus 5.5`; it joins the family whose ids end in that word.
fn alias_family_and_version(
    choice: &SessionConfigSelectOption,
    families: &[&String],
) -> Option<(String, Vec<u32>)> {
    let (word, version) = choice.name.trim().rsplit_once(' ')?;
    let version = parse_version(&[version])?;
    let word = word.trim().to_ascii_lowercase();
    let family = families
        .iter()
        .find(|family| family.split_once('-').is_some_and(|(_, name)| name == word))?;
    Some(((*family).clone(), version))
}

/// `choices` as a `current` group of each family's newest models and an `older` group of the
/// rest, or left ungrouped when nothing is older. A choice with no known family stays current.
#[must_use]
pub fn tiered(choices: Vec<SessionConfigSelectOption>) -> SessionConfigSelectOptions {
    let mut versions: Vec<_> = choices
        .iter()
        .map(|choice| family_and_version(&choice.value.0))
        .collect();
    let families: Vec<String> = versions.iter().flatten().map(|(f, _)| f.clone()).collect();
    let families: Vec<&String> = families.iter().collect();
    for (choice, parsed) in choices.iter().zip(versions.iter_mut()) {
        if parsed.is_none() {
            *parsed = alias_family_and_version(choice, &families);
        }
    }
    let mut newest: BTreeMap<&String, &Vec<u32>> = BTreeMap::new();
    for (family, version) in versions.iter().flatten() {
        let best = newest.entry(family).or_insert(version);
        if version > *best {
            *best = version;
        }
    }
    let (mut unversioned, mut current, mut older) = (Vec::new(), Vec::new(), Vec::new());
    for (choice, parsed) in choices.into_iter().zip(&versions) {
        match parsed {
            None => unversioned.push(choice),
            Some((family, version)) if newest[family] == version => current.push(choice),
            Some(_) => older.push(choice),
        }
    }
    current.append(&mut unversioned);
    if older.is_empty() {
        return SessionConfigSelectOptions::Ungrouped(current);
    }
    SessionConfigSelectOptions::Grouped(vec![
        SessionConfigSelectGroup::new(CURRENT, "Current", current),
        SessionConfigSelectGroup::new(OLDER, "Older", older),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn groups(choices: &[(&str, &str)]) -> Vec<(String, Vec<String>)> {
        let choices = choices
            .iter()
            .map(|(value, name)| SessionConfigSelectOption::new(*value, *name))
            .collect();
        let values = |options: &[SessionConfigSelectOption]| {
            options.iter().map(|c| c.value.0.to_string()).collect()
        };
        match tiered(choices) {
            SessionConfigSelectOptions::Ungrouped(options) => {
                vec![(String::new(), values(&options))]
            }
            SessionConfigSelectOptions::Grouped(groups) => groups
                .iter()
                .map(|group| (group.name.clone(), values(&group.options)))
                .collect(),
            _ => panic!("an unknown options shape"),
        }
    }

    #[test]
    fn a_p_between_digits_reads_as_a_decimal_point() {
        assert_eq!(
            family_and_version("glm-5p3"),
            Some(("glm-".to_string(), vec![5, 3]))
        );
        assert_eq!(
            family_and_version("glm-5p3-flash"),
            Some(("glm-flash".to_string(), vec![5, 3]))
        );
        assert_eq!(family_and_version("glm-5p"), None);
    }

    #[test]
    fn an_alias_takes_the_version_its_label_names() {
        let groups = groups(&[
            ("default", "Default (recommended)"),
            ("opus", "Opus 5.5"),
            ("haiku", "Haiku 5.5"),
            ("claude-haiku-4-5-20251001", "Haiku 4.5"),
            ("claude-opus-5", "Opus 5"),
            ("claude-opus-4-8", "Opus 4.8"),
        ]);
        assert_eq!(
            groups,
            [
                (
                    "Current".to_string(),
                    ["opus", "haiku", "default"].map(String::from).to_vec()
                ),
                (
                    "Older".to_string(),
                    [
                        "claude-haiku-4-5-20251001",
                        "claude-opus-5",
                        "claude-opus-4-8"
                    ]
                    .map(String::from)
                    .to_vec()
                ),
            ]
        );
    }

    #[test]
    fn an_alias_no_listed_family_names_stays_current() {
        let groups = groups(&[("fable", "Fable 5.1"), ("claude-opus-5", "Opus 5")]);
        assert_eq!(
            groups,
            [(
                String::new(),
                ["claude-opus-5", "fable"].map(String::from).to_vec()
            )]
        );
    }
}
