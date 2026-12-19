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
    Gemini,
    Mistral,
    Qwen,
    Muse,
}

impl Vendor {
    #[must_use]
    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Gpt => "gpt",
            Self::Gemini => "gemini",
            Self::Mistral => "mistral",
            Self::Qwen => "qwen",
            Self::Muse => "muse",
        }
    }
}

/// Mistral ids that carry a release month where the version goes, with the id they name.
/// <https://docs.mistral.ai/inference/conversations/reasoning>
const MISTRAL_DATED: [(&str, &str); 1] = [("mistral-small-2603", "mistral-small-4")];

impl ModelName {
    /// Reads `claude-<family>-<version>[-<yyyymmdd>]`,
    /// `gpt-<version>[-<family>][-<variant>…]`,
    /// `gemini-<version>[-<family>][-<variant>…]`,
    /// `mistral-<family>-<version>[-<yy>-<mm>][-<variant>…]` (or a dated id `MISTRAL_DATED` names),
    /// `qwen<version>-<family>[-<mmdd>|<yyyymmdd>|<yyyy>-<mm>-<dd>][-<variant>…]`
    /// and `muse-<family>-<version>[-<variant>…]`, after a `vendor/` prefix and
    /// with a bracketed `[1m]` as a variant.
    #[must_use]
    pub(crate) fn parse(id: &str) -> Option<Self> {
        let unprefixed = id.rsplit('/').next().unwrap_or(id);
        let (base, bracketed) = match unprefixed.strip_suffix(']').and_then(|s| s.split_once('[')) {
            Some((base, variant)) => (base, Some(variant)),
            None => (unprefixed, None),
        };
        let base = MISTRAL_DATED
            .iter()
            .find(|(dated, _)| *dated == base)
            .map_or(base, |(_, versioned)| versioned);
        let mut segments = base.split('-');
        let first = segments.next()?;
        let mut name = match first {
            "claude" => parse_family_first(Vendor::Claude, segments, false)?,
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
            "gemini" => {
                let version = parse_version(segments.next()?)?;
                let family = segments.next().filter(|s| is_word(s)).map(str::to_string);
                Self {
                    vendor: Vendor::Gemini,
                    family,
                    version,
                    variant: segments.map(str::to_string).collect(),
                }
            }
            "mistral" => parse_family_first(Vendor::Mistral, segments, true)?,
            "muse" => parse_family_first(Vendor::Muse, segments, false)?,
            other => parse_qwen(other, segments)?,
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

    /// Reads an alias's label, such as `Opus 5.5`, `Claude Opus 5.5`, `Gemini 4 Neon`,
    /// `Mistral Large 4`, `Qwen 4 Max` or `Muse Wonder 1.0`.
    #[must_use]
    pub(crate) fn from_label(label: &str) -> Option<Self> {
        let trimmed = label.trim();
        let words: Vec<&str> = trimmed.split_whitespace().collect();
        match words.as_slice() {
            [vendor, version, family]
                if vendor.eq_ignore_ascii_case("gemini") && is_word(family) =>
            {
                return Some(Self {
                    vendor: Vendor::Gemini,
                    family: Some(family.to_ascii_lowercase()),
                    version: parse_version(version)?,
                    variant: Vec::new(),
                });
            }
            [vendor, version, family] if vendor.eq_ignore_ascii_case("qwen") && is_word(family) => {
                return Some(Self {
                    vendor: Vendor::Qwen,
                    family: Some(family.to_ascii_lowercase()),
                    version: parse_version(version)?,
                    variant: Vec::new(),
                });
            }
            [qwen_version, family]
                if qwen_version_of(qwen_version).is_some() && is_word(family) =>
            {
                return Some(Self {
                    vendor: Vendor::Qwen,
                    family: Some(family.to_ascii_lowercase()),
                    version: parse_version(qwen_version_of(qwen_version)?)?,
                    variant: Vec::new(),
                });
            }
            [vendor, family, version]
                if vendor.eq_ignore_ascii_case("mistral") && is_word(family) =>
            {
                return Some(Self {
                    vendor: Vendor::Mistral,
                    family: Some(family.to_ascii_lowercase()),
                    version: parse_version(version)?,
                    variant: Vec::new(),
                });
            }
            [vendor, family, version] if vendor.eq_ignore_ascii_case("muse") && is_word(family) => {
                return Some(Self {
                    vendor: Vendor::Muse,
                    family: Some(family.to_ascii_lowercase()),
                    version: parse_version(version)?,
                    variant: Vec::new(),
                });
            }
            _ => {}
        }
        let (family, version) = trimmed.rsplit_once(' ')?;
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
            Vendor::Gemini => {
                let mut words = vec![format!("Gemini {version}")];
                words.extend(self.family_name());
                words
            }
            Vendor::Mistral => vec![
                "Mistral".to_string(),
                self.family_name().unwrap_or_default(),
                version,
            ],
            Vendor::Qwen => vec![
                format!("Qwen {version}"),
                self.family_name().unwrap_or_default(),
            ],
            Vendor::Muse => vec![
                "Muse".to_string(),
                self.family_name().unwrap_or_default(),
                version,
            ],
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

fn parse_family_first<'a>(
    vendor: Vendor,
    mut segments: impl Iterator<Item = &'a str>,
    drop_year_month: bool,
) -> Option<ModelName> {
    let family = segments.next().filter(|s| is_word(s))?;
    let mut numeric = Vec::new();
    let mut rest = Vec::new();
    for segment in segments {
        if !rest.is_empty() || !is_number(segment) {
            rest.push(segment);
        } else if !is_date(segment) {
            numeric.push(segment);
        }
    }
    if drop_year_month
        && numeric.len() >= 3
        && let [.., yy, mm] = numeric.as_slice()
        && is_year_month(yy, mm)
    {
        numeric.truncate(numeric.len() - 2);
    }
    let mut version = Vec::new();
    for segment in numeric {
        version.extend(parse_version(segment)?);
    }
    Some(ModelName {
        vendor,
        family: Some(family.to_string()),
        version,
        variant: rest.into_iter().map(str::to_string).collect(),
    })
}

fn parse_qwen<'a>(first: &str, mut segments: impl Iterator<Item = &'a str>) -> Option<ModelName> {
    let version = if first == "qwen" {
        parse_version(segments.next()?)?
    } else {
        let rest = first.strip_prefix("qwen")?;
        parse_version(rest)?
    };
    let family = segments.next().filter(|s| is_word(s))?;
    let tail: Vec<&str> = segments.collect();
    let variant_slice = match tail.as_slice() {
        [stamp, rest @ ..] if is_date(stamp) || is_month_day(stamp) => rest,
        [yyyy, mm, dd, rest @ ..] if is_iso_date(yyyy, mm, dd) => rest,
        other => other,
    };
    Some(ModelName {
        vendor: Vendor::Qwen,
        family: Some(family.to_string()),
        version,
        variant: variant_slice.iter().map(|s| (*s).to_string()).collect(),
    })
}

/// The version after a `qwen` prefix of any case, as `Qwen3.8` carries `3.8`.
fn qwen_version_of(word: &str) -> Option<&str> {
    let (prefix, version) = (word.get(..4)?, word.get(4..)?);
    (prefix.eq_ignore_ascii_case("qwen") && !version.is_empty()).then_some(version)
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

fn is_year_month(yy: &str, mm: &str) -> bool {
    yy.len() == 2
        && mm.len() == 2
        && yy.parse::<u32>().is_ok_and(|y| y >= 20)
        && mm.parse::<u32>().is_ok_and(|m| (1..=12).contains(&m))
}

fn is_month_day(segment: &str) -> bool {
    segment.len() == 4
        && segment.chars().all(|c| c.is_ascii_digit())
        && segment[..2]
            .parse::<u32>()
            .is_ok_and(|m| (1..=12).contains(&m))
        && segment[2..]
            .parse::<u32>()
            .is_ok_and(|d| (1..=31).contains(&d))
}

fn is_iso_date(yyyy: &str, mm: &str, dd: &str) -> bool {
    yyyy.len() == 4
        && yyyy.parse::<u32>().is_ok_and(|y| y >= 2020)
        && mm.len() == 2
        && mm.parse::<u32>().is_ok_and(|m| (1..=12).contains(&m))
        && dd.len() == 2
        && dd.parse::<u32>().is_ok_and(|d| (1..=31).contains(&d))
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
    fn a_gemini_model_reads_its_version_family_and_variant() {
        assert_eq!(model_name("gemini-4-hydrogen"), "Gemini 4 Hydrogen");
        assert_eq!(model_name("gemini-4-neon"), "Gemini 4 Neon");
        assert_eq!(model_name("gemini-4-carbon"), "Gemini 4 Carbon");
        assert_eq!(model_name("google/gemini-4-argon"), "Gemini 4 Argon");
        assert_eq!(
            model_name("google/gemini-3.1-pro-preview"),
            "Gemini 3.1 Pro Preview"
        );
        assert_eq!(model_name("gemini-3.8-flash"), "Gemini 3.8 Flash");
        assert_eq!(model_name("gemini-4-neon[1m]"), "Gemini 4 Neon 1M");
        let label = ModelName::from_label("Gemini 4 Neon").expect("parsed");
        assert_eq!(label.family_id().as_deref(), Some("gemini-neon"));
        assert_eq!(label.version, [4]);
        assert!(ModelName::from_label("Orchestrator (Neon)").is_none());
    }

    #[test]
    fn mistral_qwen_and_muse_models_read_by_their_rules() {
        assert_eq!(model_name("mistral-small-4-0-26-03"), "Mistral Small 4.0");
        assert_eq!(model_name("mistral-medium-3-5-26-04"), "Mistral Medium 3.5");
        assert_eq!(model_name("mistral-large-4-0"), "Mistral Large 4.0");
        assert_eq!(model_name("mistralai/mistral-large-4"), "Mistral Large 4");
        assert_eq!(model_name("mistral-small-2603"), "Mistral Small 4");
        assert_eq!(
            ModelName::parse("mistralai/mistral-small-2603").map(|n| n.version),
            Some(vec![4])
        );
        assert_eq!(model_name("qwen/qwen3.8-flash"), "Qwen 3.8 Flash");
        assert_eq!(model_name("qwen3.7-plus"), "Qwen 3.7 Plus");
        assert_eq!(model_name("qwen/qwen3.8-max-0902"), "Qwen 3.8 Max");
        assert_eq!(model_name("qwen4-max"), "Qwen 4 Max");
        assert_eq!(model_name("qwen3.8-max-2026-09-02"), "Qwen 3.8 Max");
        assert_eq!(model_name("qwen3.8-flash-next"), "Qwen 3.8 Flash Next");
        assert_eq!(
            model_name("qwen3.8-max-2026-09-02-next"),
            "Qwen 3.8 Max Next"
        );
        assert_eq!(model_name("qwen3.8-max-0902-next"), "Qwen 3.8 Max Next");
        assert_eq!(model_name("meta/muse-spark-1.3"), "Muse Spark 1.3");
        assert_eq!(model_name("muse-wonder-1.0"), "Muse Wonder 1.0");
        assert_eq!(model_name("muse-wonder-1.0-full"), "Muse Wonder 1.0 Full");

        assert_eq!(
            ModelName::from_label("Mistral Large 4")
                .and_then(|n| n.family_id())
                .as_deref(),
            Some("mistral-large")
        );
        assert_eq!(
            ModelName::from_label("Qwen 4 Max")
                .and_then(|n| n.family_id())
                .as_deref(),
            Some("qwen-max")
        );
        assert_eq!(
            ModelName::from_label("Qwen3.8 Flash")
                .and_then(|n| n.family_id())
                .as_deref(),
            Some("qwen-flash")
        );
        assert_eq!(
            ModelName::from_label("Muse Wonder 1.0")
                .and_then(|n| n.family_id())
                .as_deref(),
            Some("muse-wonder")
        );
    }

    #[test]
    fn a_label_whose_fourth_byte_splits_a_character_is_not_a_model() {
        assert!(ModelName::from_label("qweé Max").is_none());
        assert!(ModelName::from_label("日本語 Max").is_none());
    }

    #[test]
    fn an_id_the_rule_cannot_parse_is_kept() {
        for id in [
            "deepseek/deepseek-v4.1-flash:US",
            "gemini-decision-1",
            "gemini-x",
            "qwen3.8-27b",
            "qwen3.6-35b-a3b",
            "mistral-large-latest",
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
