/// The messages a turn has said.
#[derive(Default)]
pub(super) struct Said {
    messages: Vec<String>,
    ended: bool,
}

impl Said {
    pub(super) fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    pub(super) fn push(&mut self, text: &str) {
        match self.messages.last_mut() {
            Some(message) if !self.ended => message.push_str(text),
            _ => self.messages.push(text.to_string()),
        }
        self.ended = false;
    }

    /// Later text is another message.
    pub(super) fn end_message(&mut self) {
        self.ended = true;
    }

    /// What `text` says beyond the turn's messages, or its last ones, when it opens with them.
    pub(super) fn beyond<'a>(&self, text: &'a str) -> &'a str {
        (0..self.messages.len())
            .find_map(|from| after(text, &self.messages[from..].concat()))
            .unwrap_or(text)
            .trim()
    }
}

/// The rest of `text` past `said`. Hermes joins a turn's messages with line breaks it never
/// streamed, so whitespace is not compared.
fn after<'a>(text: &'a str, said: &str) -> Option<&'a str> {
    let rest = said
        .chars()
        .filter(|char| !char.is_whitespace())
        .try_fold(text, |rest, char| rest.trim_start().strip_prefix(char))?;
    (rest.is_empty() || rest.starts_with(char::is_whitespace)).then_some(rest)
}
