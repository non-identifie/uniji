//! The model family a vendor starts a session on, where the backend marks no
//! default model.

use std::sync::LazyLock;

use serde::Deserialize;

const DEFAULT_MODELS_TOML: &str = include_str!("default_models.toml");

/// One family a vendor defaults to, with where and when it was read.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct DefaultFamily {
    /// `<vendor>-<family>`, such as `claude-opus`.
    pub(crate) id: String,
    pub(crate) source: String,
    /// The day `source` was read, `YYYY-MM-DD`.
    pub(crate) read: String,
}

#[derive(Deserialize)]
struct Table {
    family: Vec<DefaultFamily>,
}

// The table is compiled in and a test parses it, so a parse failure cannot reach a caller.
#[allow(clippy::expect_used)]
static TABLE: LazyLock<Vec<DefaultFamily>> = LazyLock::new(|| {
    toml::from_str::<Table>(DEFAULT_MODELS_TOML)
        .expect("default_models.toml is compiled in and pinned by a test")
        .family
});

/// Every entry of the embedded table, first preferred.
#[must_use]
pub(crate) fn default_families() -> &'static [DefaultFamily] {
    &TABLE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_default_family_cites_its_source_and_read_date() {
        let ids: Vec<_> = default_families().iter().map(|f| f.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "claude-opus",
                "gpt-sol",
                "gemini-neon",
                "mistral-large",
                "qwen-max",
                "muse-spark",
            ]
        );
        for family in default_families() {
            assert!(!family.source.is_empty(), "{}", family.id);
            assert_eq!(family.read.len(), 10, "{}: {}", family.id, family.read);
        }
    }
}
