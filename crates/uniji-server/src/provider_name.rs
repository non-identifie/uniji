//! What a model provider's slug reads as where a person sees it.

const NAMES: &[(&str, &str)] = &[
    ("claude-agent-sdk", "Claude"),
    ("openai-codex", "Codex"),
    ("llama.cpp", "llama.cpp"),
];

/// The display name of a provider slug: its name in the table, else the slug.
#[must_use]
pub fn provider_name(slug: &str) -> String {
    NAMES
        .iter()
        .find(|(known, _)| *known == slug)
        .map_or(slug, |(_, name)| name)
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_known_slug_reads_as_its_name() {
        for (slug, name) in NAMES {
            assert_eq!(provider_name(slug), *name);
        }
        assert_eq!(provider_name("claude-agent-sdk"), "Claude");
        assert_eq!(provider_name("openai-codex"), "Codex");
        assert_eq!(provider_name("llama.cpp"), "llama.cpp");
    }

    #[test]
    fn an_unknown_slug_reads_as_itself() {
        assert_eq!(provider_name("llama-local"), "llama-local");
    }
}
