//! What the plugin says on the daemon's log.

/// Says each thing once until another is said.
#[derive(Debug, Default)]
pub(crate) struct Log {
    last: String,
}

impl Log {
    pub(crate) fn say(&mut self, what: &str) {
        if self.last != what {
            eprintln!("uniji-github: {what}");
            self.last = what.to_string();
        }
    }
}
