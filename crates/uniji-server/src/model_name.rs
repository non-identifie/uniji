//! A model id read the way a backend names it: *Opus 5.5*, *GPT-6 Astra 900K*.

/// An id parsed into vendor, family, version and variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ModelName {
    pub(crate) vendor: Vendor,
    pub(crate) family: Option<String>,
    pub(crate) version: Vec<u32>,
    pub(crate) variant: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Vendor {
    Claude,
    Gpt,
}

impl Vendor {
    #[must_use]
    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Gpt => "gpt",
        }
    }
}

impl ModelName {
    /// Reads `claude-<family>-<version>[-<yyyymmdd>]` and
    /// `gpt-<version>[-<family>][-<variant>…]`, after a `vendor/` prefix and
    /// with a bracketed `[1m]` as a variant.
    #[must_use]
    pub(crate) fn parse(id: &str) -> Option<Self> {
        let unprefixed = id.rsplit('/').next().unwrap_or(id);
        let (base, bracketed) = match unprefixed.strip_suffix(']').and_then(|s| s.split_once('[')) {
            Some((base, variant)) => (base, Some(variant)),
            None => (unprefixed, None),
        };
        let mut segments = base.split('-');
        let mut name = match segments.next()? {
            "claude" => {
                let family = segments.next().filter(|s| is_word(s))?;
                let mut version = Vec::new();
                let mut rest = Vec::new();
                for segment in segments {
                    if !rest.is_empty() || !is_number(segment) {
                        rest.push(segment);
                    } else if !is_date(segment) {
                        version.extend(parse_version(segment)?);
                    }
                }
                Self {
                    vendor: Vendor::Claude,
                    family: Some(family.to_string()),
                    version,
                    variant: rest.into_iter().map(str::to_string).collect(),
                }
            }
            "gpt" => {
                let version = parse_version(segments.next()?)?;
                let family = segments.next().filter(|s| is_word(s)).map(str::to_string);
                Self {
                    vendor: Vendor::Gpt,
                    family,
                    version,
                    variant: segments.map(str::to_string).collect(),
                }
            }
            _ => return None,
        };
        if name.version.is_empty() || name.variant.iter().any(String::is_empty) {
            return None;
        }
        name.variant.extend(bracketed.map(str::to_string));
        Some(name)
    }

    /// Reads a choice's value, with any `provider:` route before the id.
    #[must_use]
    pub(crate) fn from_value(value: &str) -> Option<Self> {
        Self::parse(value.split_once(':').map_or(value, |(_, model)| model))
    }

    /// Reads an alias's label, `Opus 5.5` or `Claude Opus 5.5`, for its Claude family.
    #[must_use]
    pub(crate) fn from_label(label: &str) -> Option<Self> {
        let (family, version) = label.trim().rsplit_once(' ')?;
        let family = family.trim().to_ascii_lowercase();
        let family = family
            .strip_prefix("claude ")
            .map_or(family.as_str(), str::trim_start);
        is_word(family).then_some(())?;
        Some(Self {
            vendor: Vendor::Claude,
            family: Some(family.to_string()),
            version: parse_version(version)?,
            variant: Vec::new(),
        })
    }

    /// `<vendor>-<family>`, the key of the rank and default tables.
    #[must_use]
    pub(crate) fn family_id(&self) -> Option<String> {
        Some(format!("{}-{}", self.vendor.id(), self.family.as_ref()?))
    }

    #[must_use]
    pub(crate) fn family_name(&self) -> Option<String> {
        self.family.as_deref().map(capitalised)
    }

    #[must_use]
    pub(crate) fn display(&self) -> String {
        let version = self
            .version
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(".");
        let mut words = match self.vendor {
            Vendor::Claude => vec![self.family_name().unwrap_or_default(), version],
            Vendor::Gpt => {
                let mut words = vec![format!("GPT-{version}")];
                words.extend(self.family_name());
                words
            }
        };
        words.extend(self.variant.iter().map(|variant| {
            if variant.starts_with(|c: char| c.is_ascii_digit()) {
                variant.to_ascii_uppercase()
            } else {
                capitalised(variant)
            }
        }));
        words.join(" ")
    }
}

/// What a person reads for `id`: its parsed name, or the id itself.
#[must_use]
pub fn model_name(id: &str) -> String {
    ModelName::parse(id).map_or_else(|| id.to_string(), |name| name.display())
}

fn is_word(segment: &str) -> bool {
    !segment.is_empty() && segment.chars().all(|c| c.is_ascii_alphabetic())
}

fn is_number(segment: &str) -> bool {
    segment.starts_with(|c: char| c.is_ascii_digit())
        && segment.chars().all(|c| c.is_ascii_digit() || c == '.')
}

fn is_date(segment: &str) -> bool {
    segment.len() == 8 && segment.chars().all(|c| c.is_ascii_digit())
}

fn parse_version(segment: &str) -> Option<Vec<u32>> {
    segment.split('.').map(|part| part.parse().ok()).collect()
}

fn capitalised(word: &str) -> String {
    let mut chars = word.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_ascii_uppercase().to_string() + chars.as_str()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_spellings_of_a_claude_model_read_alike() {
        assert_eq!(model_name("claude-opus-5-5"), "Opus 5.5");
        assert_eq!(model_name("anthropic/claude-opus-5.5"), "Opus 5.5");
        assert_eq!(model_name("claude-fable-5.1"), "Fable 5.1");
        assert_eq!(model_name("claude-sonnet-5"), "Sonnet 5");
    }

    #[test]
    fn a_dated_claude_id_drops_its_date() {
        assert_eq!(model_name("claude-opus-4-5-20251101"), "Opus 4.5");
        assert_eq!(model_name("claude-sonnet-4-20250514"), "Sonnet 4");
        assert_eq!(
            ModelName::parse("claude-haiku-4-5-20251001").map(|n| n.version),
            Some(vec![4, 5])
        );
    }

    #[test]
    fn a_gpt_model_keeps_its_variant_as_a_suffix() {
        assert_eq!(model_name("gpt-6-astra"), "GPT-6 Astra");
        assert_eq!(model_name("gpt-6-astra-900k"), "GPT-6 Astra 900K");
        assert_eq!(model_name("openai/gpt-6.1-sol"), "GPT-6.1 Sol");
        assert_eq!(
            model_name("openai/gpt-6-astra-pro-fast"),
            "GPT-6 Astra Pro Fast"
        );
        assert_eq!(model_name("openai/gpt-5.5"), "GPT-5.5");
        assert_eq!(model_name("claude-opus-5-5[1m]"), "Opus 5.5 1M");
    }

    #[test]
    fn an_id_the_rule_cannot_parse_is_kept() {
        for id in [
            "deepseek/deepseek-v4.1-flash:US",
            "google/gemini-4-argon",
            "opus",
            "default",
            "local-llama",
            "claude-3-5-sonnet",
            "gpt-x",
            "claude-opus",
        ] {
            assert_eq!(model_name(id), id);
        }
    }

    #[test]
    fn a_label_may_lead_with_its_vendor() {
        let name = ModelName::from_label("Claude Opus 5.5").expect("parsed");
        assert_eq!(name.family_id().as_deref(), Some("claude-opus"));
        assert_eq!(name.version, [5, 5]);
        assert_eq!(ModelName::from_label("Opus 5.5"), Some(name));
    }

    #[test]
    fn a_family_is_keyed_by_vendor() {
        let name = ModelName::parse("gpt-6.1-sol-900k").expect("parsed");
        assert_eq!(name.family_id().as_deref(), Some("gpt-sol"));
        assert_eq!(name.variant, ["900k"]);
        assert_eq!(name.version, [6, 1]);
    }
}
