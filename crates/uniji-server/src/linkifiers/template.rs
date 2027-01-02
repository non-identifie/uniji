//! A text with named holes, `{name}`: RFC 6570's first level, which a rule's address and label
//! are filled by.

use super::LinkifierError;

#[derive(Debug, Clone)]
pub(super) struct Template(Vec<Part>);

#[derive(Debug, Clone)]
enum Part {
    Literal(String),
    Hole(String),
}

impl Template {
    /// Refuses the operators and modifiers of RFC 6570's later levels rather than misreading them.
    pub(super) fn parse(spelled: &str) -> Result<Self, LinkifierError> {
        let refused = || LinkifierError::Template(spelled.to_string());
        let mut parts = Vec::new();
        let mut rest = spelled;
        while let Some((literal, after)) = rest.split_once('{') {
            let (name, following) = after.split_once('}').ok_or_else(refused)?;
            let named = !name.is_empty()
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                && !literal.contains('}');
            if !named {
                return Err(refused());
            }
            parts.push(Part::Literal(literal.to_string()));
            parts.push(Part::Hole(name.to_string()));
            rest = following;
        }
        if rest.contains('}') {
            return Err(refused());
        }
        parts.push(Part::Literal(rest.to_string()));
        Ok(Self(parts))
    }

    pub(super) fn holes(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(|part| match part {
            Part::Hole(name) => Some(name.as_str()),
            Part::Literal(_) => None,
        })
    }

    pub(super) fn fill(&self, value: impl Fn(&str) -> String) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Literal(text) => text.clone(),
                Part::Hole(name) => value(name),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_template_fills_each_hole_and_keeps_the_rest() {
        let template = Template::parse("{repo}#{n}!").expect("parses");
        assert_eq!(template.holes().collect::<Vec<_>>(), ["repo", "n"]);
        assert_eq!(template.fill(|name| format!("<{name}>")), "<repo>#<n>!");
    }

    #[test]
    fn a_template_past_the_first_level_or_unbalanced_is_refused() {
        for spelled in [
            "{+path}", "{a,b}", "{a:3}", "{a*}", "{}", "{a", "a}", "}{a}",
        ] {
            assert!(Template::parse(spelled).is_err(), "{spelled}");
        }
    }
}
