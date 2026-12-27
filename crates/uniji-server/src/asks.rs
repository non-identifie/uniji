//! The requests a server holds for a person, and what the latest of them resolved with.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{Mutex as TurnMutex, OwnedMutexGuard, watch};
use uniji_protocol::IndexMap;

pub use request::{Raised, Request, ResolutionOf};

mod request;

const RESOLUTIONS_KEPT: usize = 256;

/// What the latest requests resolved with, so a late answer can be told.
#[derive(Debug)]
pub struct Resolutions<R> {
    of: HashMap<String, R>,
    oldest_first: VecDeque<String>,
}

impl<R> Default for Resolutions<R> {
    fn default() -> Self {
        Self {
            of: HashMap::new(),
            oldest_first: VecDeque::new(),
        }
    }
}

impl<R> Resolutions<R> {
    /// Bounded: the oldest resolution kept makes room.
    pub fn keep(&mut self, id: &str, resolution: R) {
        if self.of.insert(id.to_string(), resolution).is_none() {
            self.oldest_first.push_back(id.to_string());
        }
        if self.oldest_first.len() > RESOLUTIONS_KEPT
            && let Some(oldest) = self.oldest_first.pop_front()
        {
            self.of.remove(&oldest);
        }
    }

    /// The resolution still kept for `id`.
    #[must_use]
    pub fn of(&self, id: &str) -> Option<&R> {
        self.of.get(id)
    }
}

/// Whose work a request holds up, read from whether a turn ran when it arrived: only
/// the agent knows (the protocol specification's *Session state* page, § State).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AskScope {
    /// Blocks the turn it arrived in, and ends with it.
    Turn,
    /// Outlives turns and their cancels, and leaves the session `idle`.
    Background,
}

impl AskScope {
    /// The scope of a request arriving now.
    #[must_use]
    pub fn arriving(turn_running: bool) -> Self {
        if turn_running {
            Self::Turn
        } else {
            Self::Background
        }
    }
}

struct Waiting<T> {
    asked: T,
    scope: AskScope,
    answering: Arc<TurnMutex<()>>,
    gone: watch::Sender<()>,
}

struct Held<T, R> {
    waiting: IndexMap<String, Waiting<T>>,
    resolutions: Resolutions<R>,
}

/// Requests waiting on a person, oldest first.
pub struct Asks<T, R>(Mutex<Held<T, R>>);

impl<T, R> std::fmt::Debug for Asks<T, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Asks")
            .field("waiting", &self.held().waiting.len())
            .finish_non_exhaustive()
    }
}

impl<T, R> Default for Asks<T, R> {
    fn default() -> Self {
        Self(Mutex::new(Held {
            waiting: IndexMap::new(),
            resolutions: Resolutions::default(),
        }))
    }
}

impl<T, R: Clone> Asks<T, R> {
    /// A second request under one id changes nothing: an event and a listing may both bring it.
    pub fn hold(&self, id: &str, asked: T, scope: AskScope) {
        self.held()
            .waiting
            .entry(id.to_string())
            .or_insert_with(|| Waiting {
                asked,
                scope,
                answering: Arc::default(),
                gone: watch::channel(()).0,
            });
    }

    /// `act` hands the agent the answer and announces the resolution, both under the lock, so
    /// nobody finds `id` gone before they are done.
    ///
    /// # Errors
    ///
    /// What `act` fails with, leaving the request waiting.
    pub fn settle<E>(
        &self,
        id: &str,
        act: impl FnOnce(&T) -> Result<R, E>,
    ) -> Result<Option<(T, R)>, E> {
        let mut held = self.held();
        let Some(waiting) = held.waiting.get(id) else {
            return Ok(None);
        };
        let resolution = act(&waiting.asked)?;
        held.resolutions.keep(id, resolution.clone());
        Ok(held
            .waiting
            .shift_remove(id)
            .map(|waiting| (waiting.asked, resolution)))
    }

    /// Holds `id` as [`Self::hold`] does, or gives a request already held `scope`: the
    /// request's own arrival says whose work it is better than a listing did. Whether
    /// that moved a held request's scope.
    pub fn arrived(&self, id: &str, asked: T, scope: AskScope) -> bool {
        let mut held = self.held();
        if let Some(waiting) = held.waiting.get_mut(id) {
            return std::mem::replace(&mut waiting.scope, scope) != scope;
        }
        held.waiting.insert(
            id.to_string(),
            Waiting {
                asked,
                scope,
                answering: Arc::default(),
                gone: watch::channel(()).0,
            },
        );
        false
    }

    /// [`Self::settle`] for every request `is` picks, none of which can refuse.
    pub fn settle_each(
        &self,
        is: impl Fn(&T, AskScope) -> bool,
        mut act: impl FnMut(&T) -> R,
    ) -> Vec<(T, R)> {
        let mut held = self.held();
        let ids: Vec<String> = held
            .waiting
            .iter()
            .filter(|(_, waiting)| is(&waiting.asked, waiting.scope))
            .map(|(id, _)| id.clone())
            .collect();
        let mut settled = Vec::new();
        for id in ids {
            if let Some(waiting) = held.waiting.shift_remove(&id) {
                let resolution = act(&waiting.asked);
                held.resolutions.keep(&id, resolution.clone());
                settled.push((waiting.asked, resolution));
            }
        }
        settled
    }

    /// Drops every waiting request with no resolution, for a caller about to hold afresh what
    /// still waits. The resolutions stay.
    pub fn forget_waiting(&self) {
        self.held().waiting.clear();
    }

    /// [`Resolutions::of`], of the requests held here.
    #[must_use]
    pub fn resolution(&self, id: &str) -> Option<R> {
        self.held().resolutions.of(id).cloned()
    }
}

impl<T, R> Asks<T, R> {
    fn held(&self) -> MutexGuard<'_, Held<T, R>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `read` runs under the lock, so it must not reach back into these requests.
    pub fn read<U>(&self, id: &str, read: impl FnOnce(&T) -> U) -> Option<U> {
        self.held()
            .waiting
            .get(id)
            .map(|waiting| read(&waiting.asked))
    }

    /// `change` runs under the lock, as [`Self::read`]'s `read` does.
    pub fn change<U>(&self, id: &str, change: impl FnOnce(&mut T) -> U) -> Option<U> {
        self.held()
            .waiting
            .get_mut(id)
            .map(|waiting| change(&mut waiting.asked))
    }

    /// Whether `id` is waiting, or its resolution still kept.
    pub fn knows(&self, id: &str) -> bool {
        let held = self.held();
        held.waiting.contains_key(id) || held.resolutions.of(id).is_some()
    }

    /// `None` once `id` settled.
    pub fn scope_of(&self, id: &str) -> Option<AskScope> {
        self.held().waiting.get(id).map(|waiting| waiting.scope)
    }

    /// Gives every request `is` picks `scope`.
    pub fn rescope(&self, scope: AskScope, mut is: impl FnMut(&T) -> bool) {
        for waiting in self.held().waiting.values_mut() {
            if is(&waiting.asked) {
                waiting.scope = scope;
            }
        }
    }

    /// Oldest first, as a snapshot lists them.
    pub fn waiting<U>(&self, pick: impl FnMut(&T) -> Option<U>) -> Vec<U> {
        self.held()
            .waiting
            .values()
            .map(|waiting| &waiting.asked)
            .filter_map(pick)
            .collect()
    }

    /// Whether a request of `scope` that `is` picks is waiting.
    pub fn holds(&self, scope: AskScope, mut is: impl FnMut(&T) -> bool) -> bool {
        self.held()
            .waiting
            .values()
            .any(|waiting| waiting.scope == scope && is(&waiting.asked))
    }

    /// The id of the oldest request `is` picks.
    pub fn find(&self, mut is: impl FnMut(&T) -> bool) -> Option<String> {
        self.held()
            .waiting
            .iter()
            .find(|(_, waiting)| is(&waiting.asked))
            .map(|(id, _)| id.clone())
    }

    /// The right to answer `id`, one caller at a time; `None` if it settled meanwhile.
    pub async fn answering(&self, id: &str) -> Option<OwnedMutexGuard<()>> {
        let answering = self.held().waiting.get(id)?.answering.clone();
        let turn = answering.lock_owned().await;
        self.held().waiting.contains_key(id).then_some(turn)
    }

    /// Waits until `id` settles.
    pub async fn gone(&self, id: &str) {
        let watching = self
            .held()
            .waiting
            .get(id)
            .map(|waiting| waiting.gone.subscribe());
        if let Some(mut watching) = watching {
            while watching.changed().await.is_ok() {}
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    fn held(ids: &[&str]) -> Asks<&'static str, u8> {
        let asks = Asks::default();
        for id in ids {
            asks.hold(id, "asked", AskScope::Turn);
        }
        asks
    }

    #[test]
    fn a_request_keeps_the_scope_it_arrived_with() {
        let asks: Asks<&'static str, u8> = Asks::default();
        asks.hold("turn", "asked", AskScope::arriving(true));
        asks.hold("background", "asked", AskScope::arriving(false));
        assert!(asks.holds(AskScope::Background, |_| true));

        assert!(asks.arrived("background", "asked", AskScope::Turn));
        asks.hold("background", "asked", AskScope::Background);
        assert!(!asks.holds(AskScope::Background, |_| true));
        assert!(asks.arrived("background", "asked", AskScope::Background));

        let settled = asks.settle_each(|_, scope| scope == AskScope::Turn, |_| 0);
        assert_eq!(settled, [("asked", 0)]);
        assert!(!asks.holds(AskScope::Turn, |_| true));
        assert!(asks.holds(AskScope::Background, |_| true));
    }

    #[test]
    fn a_request_is_rescoped_and_changed_in_place() {
        let asks: Asks<u8, ()> = Asks::default();
        for (id, asked) in [("a", 1), ("b", 2)] {
            asks.hold(id, asked, AskScope::Background);
        }
        asks.rescope(AskScope::Turn, |asked| *asked == 1);
        assert_eq!(asks.scope_of("a"), Some(AskScope::Turn));
        assert_eq!(asks.scope_of("b"), Some(AskScope::Background));
        assert_eq!(asks.scope_of("c"), None);

        assert_eq!(
            asks.change("b", |asked| std::mem::replace(asked, 3)),
            Some(2)
        );
        assert_eq!(asks.change("c", |_| ()), None);
        assert_eq!(asks.waiting(|asked| Some(*asked)), [1, 3]);
    }

    #[test]
    fn a_request_settles_once_and_the_late_answer_is_told_what_won() {
        let asks = held(&["b", "a"]);
        assert_eq!(asks.resolution("a"), None);
        assert_eq!(asks.settle::<()>("a", |_| Ok(1)), Ok(Some(("asked", 1))));
        assert_eq!(asks.settle::<()>("a", |_| Ok(2)), Ok(None));
        assert_eq!(asks.resolution("a"), Some(1));
        assert_eq!(asks.waiting(|asked| Some(*asked)).len(), 1);
    }

    #[test]
    fn a_refused_answer_leaves_its_request_waiting() {
        let asks = held(&["a"]);
        assert_eq!(asks.settle("a", |_| Err("refused")), Err("refused"));
        assert_eq!(asks.resolution("a"), None);
        assert_eq!(asks.settle::<()>("a", |_| Ok(1)), Ok(Some(("asked", 1))));
    }

    #[test]
    fn requests_are_listed_oldest_first_and_held_once() {
        let asks: Asks<u8, ()> = Asks::default();
        for (id, asked) in [("z", 1), ("a", 2), ("z", 3)] {
            asks.hold(id, asked, AskScope::Turn);
        }
        assert_eq!(asks.waiting(|asked| Some(*asked)), [1, 2]);
        assert_eq!(asks.find(|asked| *asked == 2).as_deref(), Some("a"));
        assert_eq!(asks.read("z", |asked| *asked), Some(1));
    }

    #[test]
    fn every_request_picked_settles_at_once() {
        let asks: Asks<u8, &str> = Asks::default();
        for (id, asked) in [("a", 1), ("b", 2), ("c", 1)] {
            asks.hold(id, asked, AskScope::Turn);
        }
        let settled = asks.settle_each(|asked, _| *asked == 1, |_| "cancelled");
        assert_eq!(settled, [(1, "cancelled"), (1, "cancelled")]);
        assert_eq!(asks.waiting(|asked| Some(*asked)), [2]);
        assert_eq!(asks.resolution("c"), Some("cancelled"));
        assert_eq!(asks.resolution("b"), None);
    }

    #[test]
    fn a_forgotten_request_resolves_nothing() {
        let asks = held(&["a", "b"]);
        assert!(asks.settle::<()>("a", |_| Ok(1)).is_ok());
        asks.forget_waiting();
        assert_eq!(asks.waiting(|asked| Some(*asked)), Vec::<&str>::new());
        assert_eq!(asks.resolution("a"), Some(1));
        assert_eq!(asks.resolution("b"), None);
    }

    #[tokio::test]
    async fn answers_to_one_request_take_turns() {
        let asks = held(&["a"]);
        let first = asks.answering("a").await.expect("its turn");
        let mut second = std::pin::pin!(asks.answering("a"));
        assert!(second.as_mut().now_or_never().is_none(), "waits its turn");
        let settled = asks.settle::<()>("a", |_| Ok(1)).expect("settles");
        assert!(settled.is_some());
        drop(first);
        assert!(second.await.is_none(), "nothing left to answer");
    }

    #[tokio::test]
    async fn a_request_is_gone_once_it_settles() {
        let asks = held(&["a"]);
        {
            let mut gone = std::pin::pin!(asks.gone("a"));
            assert_eq!(gone.as_mut().now_or_never(), None);
            let settled = asks.settle::<()>("a", |_| Ok(1)).expect("settles");
            assert!(settled.is_some());
            assert_eq!(gone.now_or_never(), Some(()));
        }
        assert_eq!(asks.gone("a").now_or_never(), Some(()));
    }

    #[test]
    fn only_the_latest_resolutions_are_kept() {
        let mut resolutions = Resolutions::default();
        for n in 0..=RESOLUTIONS_KEPT {
            resolutions.keep(&n.to_string(), n);
        }
        assert_eq!(resolutions.of("0"), None);
        assert_eq!(resolutions.of("1"), Some(&1));
        assert_eq!(resolutions.of.len(), RESOLUTIONS_KEPT);
    }
}
