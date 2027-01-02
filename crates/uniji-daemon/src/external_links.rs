//! The references to other systems in messages, marked by the built-in rules and then by those
//! the plugins bring.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Semaphore, SemaphorePermit, oneshot};
use uniji_protocol::external_link::ExternalLink;
use uniji_server::linkifiers::Linkifiers;

use crate::agent_plugins::AgentPlugins;

/// How many threads mark at once. One that outlives its deadline keeps its place, so a folder that
/// stalls holds this many and no more.
static MARKING: Semaphore = Semaphore::const_new(4);

/// A message's text, and the spans of it something else already marks.
pub(crate) struct Unmarked {
    pub(crate) text: String,
    pub(crate) claimed: Vec<Range<usize>>,
}

/// The external links of each of `messages`, by the rules `plugins` holds now. Past `deadline`,
/// which a folder that stalls or a slow pattern can reach, by the built-in rules alone.
pub(crate) async fn found_in(
    plugins: &AgentPlugins,
    messages: Vec<Unmarked>,
    deadline: Duration,
) -> Vec<Vec<ExternalLink>> {
    if messages.is_empty() || plugins.folder().is_none() {
        return marked_by(Linkifiers::built_in(), &messages);
    }
    let messages = Arc::new(messages);
    let marking = async {
        let place = MARKING.acquire().await.ok()?;
        let marked = marked_aside(place, plugins.clone(), Arc::clone(&messages));
        marked.await.ok()
    };
    match tokio::time::timeout(deadline, marking).await {
        Ok(Some(found)) => found,
        Ok(None) => {
            tracing::warn!("the plugins' linkifier rules were not applied");
            marked_by(Linkifiers::built_in(), &messages)
        }
        Err(_) => {
            tracing::warn!(?deadline, "the plugins' linkifier rules took too long");
            marked_by(Linkifiers::built_in(), &messages)
        }
    }
}

/// On a thread of its own rather than tokio's, which a daemon that stops would wait for.
fn marked_aside(
    place: SemaphorePermit<'static>,
    plugins: AgentPlugins,
    messages: Arc<Vec<Unmarked>>,
) -> oneshot::Receiver<Vec<Vec<ExternalLink>>> {
    let (answer, answered) = oneshot::channel();
    let mark = move || {
        let _place = place;
        let rules = plugins.read().linkifiers();
        if let Some(found) = marked_while(|| !answer.is_closed(), &rules, &messages) {
            let _ = answer.send(found);
        }
    };
    if let Err(error) = std::thread::Builder::new()
        .name("linkifiers".into())
        .spawn(mark)
    {
        tracing::warn!(%error, "no thread to mark external links on");
    }
    answered
}

/// Asks before each message whether the marks are still awaited, and answers `None` once not.
fn marked_while(
    is_awaited: impl Fn() -> bool,
    rules: &Linkifiers,
    messages: &[Unmarked],
) -> Option<Vec<Vec<ExternalLink>>> {
    messages
        .iter()
        .map(|message| is_awaited().then(|| rules.links(&message.text, &message.claimed)))
        .collect()
}

fn marked_by(rules: &Linkifiers, messages: &[Unmarked]) -> Vec<Vec<ExternalLink>> {
    messages
        .iter()
        .map(|message| rules.links(&message.text, &message.claimed))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn a_marking_nobody_awaits_any_more_stops_before_its_next_message() {
        let unmarked = || Unmarked {
            text: "https://github.com/acme/app/issues/7".into(),
            claimed: Vec::new(),
        };
        let messages = [unmarked(), unmarked(), unmarked()];
        let asked = Cell::new(0);
        let marked = |awaited_for: usize| {
            asked.set(0);
            let is_awaited = || asked.replace(asked.get() + 1) < awaited_for;
            marked_while(is_awaited, Linkifiers::built_in(), &messages)
        };
        assert_eq!(marked(3).map(|found| found.len()), Some(3));
        assert_eq!(marked(1), None);
        assert_eq!(asked.get(), 2);
    }
}
