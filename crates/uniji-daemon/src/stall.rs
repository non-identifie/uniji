//! Test-only seams: a way to hold a critical section open at an exact point,
//! so a regression test can act on a *held* lock rather than race for one.
//!
//! Each seam is a pair of rendezvous around a line of production code, armed
//! by a test and a no-op for everyone else. Where they sit and what each one
//! proves is documented on [`Stalls`]' fields and at the seams themselves.
//!
//! **Every seam is owned by the [`SharedState`] it belongs to**, so tests sharing the binary
//! cannot consume each other's arming: stub session ids and `Arc` addresses repeat across tests.
//!
//! [`SharedState`]: crate::state::SharedState

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

/// How long either side of a seam waits before giving up and failing the test.
///
/// A [`Notify`] alone never ends a wait for a party that never arrives. Generous enough that a
/// parallel workspace run cannot trip it on scheduling alone.
const LIMIT: Duration = Duration::from_secs(30);

/// Awaits one half of a seam, or panics naming what never came.
async fn rendezvous(notify: &Notify, seam: &'static str, awaited: &str) {
    let arrived = tokio::time::timeout(LIMIT, notify.notified()).await;
    assert!(
        arrived.is_ok(),
        "the `{seam}` stall waited {LIMIT:?} for {awaited}, which never came"
    );
}

/// One armed seam: the call stops there and waits for the test to let it on.
pub(crate) struct Stall {
    at_seam: Notify,
    let_through: Notify,
    seam: &'static str,
}

impl Stall {
    fn new(seam: &'static str) -> Arc<Self> {
        Arc::new(Self {
            at_seam: Notify::new(),
            let_through: Notify::new(),
            seam,
        })
    }

    /// Resolves once the call has genuinely reached the seam — a signal from
    /// inside it, not a guess about timing.
    pub(crate) async fn reached(&self) {
        rendezvous(&self.at_seam, self.seam, "the seam to be reached").await;
    }

    /// Lets the held call proceed.
    pub(crate) fn release(&self) {
        self.let_through.notify_one();
    }
}

/// Seams for calls that concern one session, keyed by its id.
///
/// The key separates sessions *within* one test; separation *between* tests is
/// the state's to provide, and only the state's — see this module's own doc
/// comment for what happens when a key is asked to do both jobs.
pub(crate) struct Registry {
    armed: Mutex<HashMap<String, Arc<Stall>>>,
    seam: &'static str,
}

impl Registry {
    fn new(seam: &'static str) -> Self {
        Self {
            armed: Mutex::new(HashMap::new()),
            seam,
        }
    }

    /// Holds the *next* call for `session_id` at the seam. Arm it after any
    /// setup the seam would otherwise catch.
    pub(crate) fn arm(&self, session_id: &str) -> Arc<Stall> {
        let stall = Stall::new(self.seam);
        self.armed
            .lock()
            .expect("the stall registry")
            .insert(session_id.to_string(), stall.clone());
        stall
    }

    /// Consumes the arming, so only the first call for the session waits and
    /// an unarmed one pays a map lookup and nothing else.
    pub(crate) async fn wait(&self, session_id: &str) {
        let armed = self
            .armed
            .lock()
            .expect("the stall registry")
            .remove(session_id);
        if let Some(stall) = armed {
            stall.at_seam.notify_one();
            rendezvous(&stall.let_through, self.seam, "the test to release it").await;
        }
    }
}

/// A seam for a call that concerns no single session, so there is nothing to
/// key on: one state, one slot.
pub(crate) struct Slot {
    armed: Mutex<Option<Arc<Stall>>>,
    seam: &'static str,
}

impl Slot {
    fn new(seam: &'static str) -> Self {
        Self {
            armed: Mutex::new(None),
            seam,
        }
    }

    /// Holds the *next* such call against this state at the seam.
    pub(crate) fn arm(&self) -> Arc<Stall> {
        let stall = Stall::new(self.seam);
        *self.armed.lock().expect("the stall slot") = Some(stall.clone());
        stall
    }

    /// Consumes the arming, so only the first call waits and an unarmed one
    /// pays a lock and nothing else.
    pub(crate) async fn wait(&self) {
        let armed = self.armed.lock().expect("the stall slot").take();
        if let Some(stall) = armed {
            stall.at_seam.notify_one();
            rendezvous(&stall.let_through, self.seam, "the test to release it").await;
        }
    }
}

/// Every test-only seam the daemon has, owned by one [`SharedState`].
///
/// [`SharedState`]: crate::state::SharedState
pub(crate) struct Stalls {
    /// Holds [`publish_session_changed`] open between reading the summary and
    /// sending it — the exact window the session-list lock has to span for the
    /// two to be one atomic step.
    ///
    /// [`publish_session_changed`]: crate::ipc::publish_session_changed
    pub(crate) publish: Registry,
    /// Holds [`list_sessions`] open between reading the session list sequence and
    /// dropping the session-list lock — the window that lock has to span for
    /// the snapshot and the sequence naming it to be one atomic read.
    ///
    /// Unkeyed where [`Self::publish`] is keyed: `list_sessions` snapshots the
    /// whole session list rather than one session, so there is no session id to key
    /// on and nothing within a test to separate.
    ///
    /// [`list_sessions`]: crate::ipc::list_sessions
    pub(crate) list: Slot,
    /// Holds a persist open between a recording's memory write and its file
    /// append — the exact window the transcript lock has to span.
    ///
    /// Without it a regression test can only *race* for that interleaving:
    /// memory order is the transcript mutex's, file order is the completion
    /// order of independent blocking `open`+`write` pairs, and on a runner
    /// that happens to complete them in submission order the two agree even
    /// with the bug in place. A test that merely usually fails against the
    /// unfixed code is not a regression test.
    ///
    /// Its own seam rather than a reuse of [`Self::publish`], despite the
    /// matching key: two unrelated seams sharing one registry would let a test
    /// arming either silently consume the other whenever both ran against the
    /// same session id.
    pub(crate) transcript: Registry,
    /// Holds a session's turn task between taking an accepted prompt and handing it
    /// to the agent, the window in which a cancel must stop a turn the agent never saw.
    pub(crate) hand_off: Registry,
    /// Holds a turn between recording its prompt and handing it to the agent.
    pub(crate) send: Registry,
    /// Holds a `replayFrom` replay between reading the session's summary and taking
    /// its transcript lock, the window in which a state change can land.
    pub(crate) replay: Registry,
    /// Holds a session's open or page between reading its snapshot and answering, the window
    /// in which a record can land above the reply's `seq`.
    pub(crate) snapshot: Registry,
    /// Holds a connection's push task with an event in hand, where an answer that keeps its
    /// place among the events waits for it.
    pub(crate) forward: Slot,
    /// Holds a permission request between applying its call and registering it.
    pub(crate) ask: Registry,
}

impl Default for Stalls {
    fn default() -> Self {
        Self {
            publish: Registry::new("publish_session_changed"),
            ask: Registry::new("await_permission"),
            list: Slot::new("list_sessions"),
            transcript: Registry::new("persist_record"),
            hand_off: Registry::new("hand_off"),
            send: Registry::new("send"),
            replay: Registry::new("replay"),
            snapshot: Registry::new("snapshot"),
            forward: Slot::new("forward"),
        }
    }
}
