//! Reaching a suspended phone through the push service.

mod ask;
mod bindings;
mod cipher;
mod detail;
mod presence;
mod relayed;
mod service;
mod tracker;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use tokio::sync::mpsc;
use tokio::time::Instant;
use uniji_protocol::{
    RpcError,
    initialize::PushCapability,
    push::{ClientPresenceNotification, PushEvent, PushRegisterRequest},
    session::SessionId,
};
use uniji_server::devices::{DeviceId, DeviceStore};
use uniji_server::sync::locked;

pub(crate) use ask::waits_on;
pub(crate) use bindings::Bindings;
#[cfg(any(test, feature = "testing"))]
pub use cipher::phone;
pub(crate) use detail::Said;
pub(crate) use presence::Presence;
pub use relayed::follow_relays;
pub use tracker::Timings;
pub(crate) use tracker::{Observation, Waiting};

use cipher::Recipient;
use detail::Detail;
use service::{Delivery, PushRequest};
use tracker::Tracker;

/// What `initialize` declares of push: the bounds a register is refused past.
pub(crate) fn capability() -> PushCapability {
    PushCapability {
        version: None,
        max_bindings: Some(bindings::MAX_BINDINGS),
        max_push_url: Some(bindings::MAX_PUSH_URL_BYTES),
        max_send_token: Some(bindings::MAX_SEND_TOKEN_BYTES),
    }
}

enum Message {
    Observed(Box<Observation>),
    Restored(SessionId, Waiting),
    Forget(SessionId),
}

/// What `start` hands the tracker of what was said before it: a host's replay can publish while
/// start-up still restores.
#[derive(Default)]
struct BeforeStart {
    restored: Vec<(SessionId, Waiting)>,
    /// The last observation of each session with an ask waiting. Dropped, the ask a host still
    /// held would be unknown, and the one behind it taken for the one already told.
    asking: HashMap<SessionId, Box<Observation>>,
}

impl BeforeStart {
    fn take_in(&mut self, message: Message) {
        match message {
            Message::Restored(session_id, waiting) => self.restored.push((session_id, waiting)),
            Message::Observed(observation) if observation.oldest_ask.is_some() => {
                self.asking
                    .insert(observation.session_id.clone(), observation);
            }
            Message::Observed(observation) => {
                self.asking.remove(&observation.session_id);
            }
            Message::Forget(session_id) => {
                self.asking.remove(&session_id);
            }
        }
    }

    fn drain(&mut self) -> impl Iterator<Item = Message> {
        let restored = self.restored.drain(..);
        let asking = self.asking.drain();
        restored
            .map(|(session_id, waiting)| Message::Restored(session_id, waiting))
            .chain(asking.map(|(_, observation)| Message::Observed(observation)))
    }
}

/// Tells a suspended phone, through the push service, what a session needs.
///
/// Fed the observations the session list makes; until `start` runs, each one without an ask is
/// dropped.
pub struct Push {
    bindings: Arc<Bindings>,
    presence: Arc<Presence>,
    timings: Timings,
    /// Set by [`Push::start`], which a test harness that never asked for push does not call.
    actor: OnceLock<mpsc::UnboundedSender<Message>>,
    before_start: std::sync::Mutex<BeforeStart>,
    /// Set by [`Push::follow_devices`]. Unset, a paired device cannot register.
    devices: OnceLock<DeviceStore>,
}

impl std::fmt::Debug for Push {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Push")
            .field("started", &self.actor.get().is_some())
            .field("timings", &self.timings)
            .finish_non_exhaustive()
    }
}

impl Push {
    /// Reads the phones' bindings from `path`; nothing is sent until `start` runs.
    pub fn new(path: PathBuf, timings: Timings) -> Self {
        Self {
            bindings: Arc::new(Bindings::load(path)),
            presence: Arc::default(),
            timings,
            actor: OnceLock::new(),
            before_start: std::sync::Mutex::default(),
            devices: OnceLock::new(),
        }
    }

    /// Spawns the actor that fires pushes. A second call changes nothing.
    pub(crate) fn start(&self) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut early = locked(&self.before_start);
        for message in early.drain() {
            let _ = tx.send(message);
        }
        if self.actor.set(tx).is_ok() {
            tokio::spawn(run(
                rx,
                self.bindings.clone(),
                self.presence.clone(),
                self.timings,
            ));
        }
    }

    /// Never awaits: the caller holds the session list.
    pub(crate) fn observe(&self, observation: Observation) {
        self.tell(Message::Observed(Box::new(observation)));
    }

    /// What a session restored at start-up already waits on, so a phone is not told it again.
    pub(crate) fn restored(&self, session_id: SessionId, waiting: Waiting) {
        self.tell(Message::Restored(session_id, waiting));
    }

    /// Drops what is owed for a session that no longer exists.
    pub(crate) fn forget(&self, session_id: SessionId) {
        self.tell(Message::Forget(session_id));
    }

    fn tell(&self, message: Message) {
        let mut early = locked(&self.before_start);
        if let Some(actor) = self.actor.get() {
            let _ = actor.send(message);
        } else {
            early.take_in(message);
        }
    }

    /// Binds a phone to the events it asked for.
    ///
    /// `device` is the paired device the request came from, `None` for a local connection.
    ///
    /// # Errors
    ///
    /// When the request is refused as malformed, or the bindings cannot be written.
    pub async fn register(
        &self,
        params: PushRegisterRequest,
        device: Option<DeviceId>,
    ) -> Result<Vec<PushEvent>, RpcError> {
        if let Some(why) = uniji_server::push_url::refusal_of(&params.push_url) {
            return Err(RpcError::invalid_params(why));
        }
        if params.send_token.is_empty() {
            return Err(RpcError::invalid_params("sendToken is empty"));
        }
        if let Some(key) = &params.key {
            Recipient::parse(key).map_err(|err| RpcError::invalid_params(err.to_string()))?;
        }
        self.bindings
            .register(params, device, self.devices.get())
            .await
            .map_err(RpcError::from)
    }

    /// Drops the bindings of each device revoked from `store`, for the daemon's life.
    pub fn follow_devices(&self, store: DeviceStore) {
        let _ = self.devices.set(store.clone());
        let bindings = self.bindings.clone();
        let mut changed = crate::revocation::Revocations::watch(
            store.clone(),
            crate::revocation::REVOCATION_POLL,
        )
        .paired();
        tokio::spawn(async move {
            loop {
                if let Err(err) = bindings.keep_paired(&store).await {
                    tracing::warn!("could not drop the push bindings of revoked devices: {err:#}");
                }
                if changed.changed().await.is_err() {
                    return;
                }
            }
        });
    }

    /// Whether any connection reports a person at it.
    #[cfg(any(test, feature = "testing"))]
    pub fn anyone_present(&self) -> bool {
        self.presence.anyone_present(Instant::now())
    }

    /// Held for a connection's life, so every way it can end reads as absent.
    pub(crate) fn connection(&self) -> ConnectionPresence {
        ConnectionPresence {
            id: self.presence.mint_connection(),
            presence: self.presence.clone(),
        }
    }
}

/// One connection's presence, ended when the connection drops.
pub(crate) struct ConnectionPresence {
    id: u64,
    presence: Arc<Presence>,
}

impl std::fmt::Debug for ConnectionPresence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionPresence")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl ConnectionPresence {
    /// Records whether a person is at this connection.
    pub(crate) fn report(&self, params: ClientPresenceNotification) {
        self.presence.report(self.id, params, Instant::now());
    }
}

impl Drop for ConnectionPresence {
    fn drop(&mut self) {
        self.presence.closed(self.id);
    }
}

async fn run(
    mut messages: mpsc::UnboundedReceiver<Message>,
    bindings: Arc<Bindings>,
    presence: Arc<Presence>,
    timings: Timings,
) {
    let mut tracker = Tracker::new(timings);
    loop {
        let deadline = tracker.next_due();
        tokio::select! {
            message = messages.recv() => match message {
                Some(Message::Observed(observation)) => tracker.observe(*observation, Instant::now()),
                Some(Message::Restored(session_id, waiting)) => tracker.restored(session_id, waiting),
                Some(Message::Forget(session_id)) => tracker.forget(&session_id),
                None => return,
            },
            () = sleep_until(deadline), if deadline.is_some() => {}
        }
        for (event, detail) in tracker.take_due(Instant::now()) {
            if presence.anyone_present(Instant::now()) {
                let session_id = &detail.session_id;
                tracing::info!(?event, %session_id, "a client is in use; dropping the push");
                continue;
            }
            fire(&bindings, event, detail, timings).await;
        }
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        tokio::time::sleep_until(deadline).await;
    }
}

async fn fire(bindings: &Arc<Bindings>, event: PushEvent, detail: Detail, timings: Timings) {
    let targets = bindings.targets(&event).await;
    if targets.is_empty() {
        return;
    }
    let collapse_id = bindings.collapse_id(&detail.session_id).await;
    let session_id = detail.session_id.clone();
    let plaintext = detail.plaintext().map(Arc::new);
    if plaintext.is_none() {
        tracing::warn!(%session_id, "the session id leaves no room for detail; sending the push without it");
    }
    for target in targets {
        let bindings = bindings.clone();
        let collapse_id = collapse_id.clone();
        let plaintext = plaintext.clone();
        let event = event.clone();
        tokio::spawn(async move {
            let ciphertext =
                target
                    .key
                    .as_ref()
                    .zip(plaintext.as_ref())
                    .and_then(|(key, plaintext)| {
                        Recipient::parse(key)
                            .and_then(|recipient| recipient.encrypt(plaintext))
                            .inspect_err(|err| {
                                tracing::warn!(%err, "sending the push without its detail");
                            })
                            .ok()
                    });
            let request = PushRequest {
                send_token: &target.send_token,
                event: &event,
                collapse_id: &collapse_id,
                ciphertext: ciphertext.as_deref(),
            };
            let mut delivery =
                service::post(&target.push_url, &request, timings.request_timeout).await;
            if delivery == Delivery::Retryable {
                delivery = service::post(&target.push_url, &request, timings.request_timeout).await;
            }
            if delivery == Delivery::Gone
                && let Err(err) = bindings.unregister(&target.send_token).await
            {
                tracing::warn!(%err, "could not drop a push binding the push service says is gone");
            }
        });
    }
}
