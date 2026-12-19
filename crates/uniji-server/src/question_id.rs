//! A permission's or an elicitation's id, which carries its session's id so a relay serving
//! several servers can route `*/respond` by the id alone. The protocol specification's
//! *Permissions* page, § A question's id.

/// The id of a question `session_id` raises, from the part the server mints or its backend
/// names, which keeps the rest of the rule.
#[must_use]
pub fn of(session_id: &str, minted: &str) -> String {
    format!("{session_id}/{minted}")
}

/// The part of `question_id` its server minted or its backend named, if `session_id` raised it.
#[must_use]
pub fn minted<'a>(session_id: &str, question_id: &'a str) -> Option<&'a str> {
    question_id.strip_prefix(session_id)?.strip_prefix('/')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_carries_its_session_and_gives_back_what_was_minted() {
        let id = of("claude:3:ses-1", "perm-9-2");
        assert_eq!(id, "claude:3:ses-1/perm-9-2");
        assert_eq!(minted("claude:3:ses-1", &id), Some("perm-9-2"));
    }

    #[test]
    fn another_sessions_id_gives_back_nothing() {
        let id = of("ses-1", "perm-1");
        assert_eq!(minted("ses-2", &id), None);
        assert_eq!(minted("ses-", &id), None);
    }
}
