//! What a greeted connection hears: the live events, its replays, its notices and the
//! stopping notice, in the order the connection is owed them.

use uniji_protocol::backend::BackendChangedNotification;

use crate::upstream_link::UpstreamLink;

use super::{
    AccountsFeed, ActiveSessions, Arc, Backend, Cut, Delivery, Event, HashMap, Held, Holds,
    LiveEvents, Notice, Numbered, OUTBOUND_DEPTH, Outbound, Outbox, Pace, Question, ReplayRequest,
    Replayed, Replaying, RpcError, Seq, ServerStoppingNotification, StateFollower, Topic, Verdict,
    broadcast, encode_message, is_reading, mpsc, oneshot, questions, queue, reflected, send,
    send_all, watch,
};
use crate::sync::locked;

/// What the forwarder reads to ask the connection the questions of the sessions active on it.
pub(super) struct Questioning {
    pub(super) activity: watch::Receiver<ActiveSessions>,
    pub(super) asked: Arc<std::sync::Mutex<questions::Asked>>,
}

#[cfg(test)]
impl Default for Questioning {
    fn default() -> Self {
        Self {
            activity: watch::channel(ActiveSessions::default()).1,
            asked: Arc::default(),
        }
    }
}

pub(super) fn emit(outbound: &Outbox, event: Event, seq: Option<Seq>) {
    match event.into_sequenced_envelope(seq) {
        Ok(envelope) => send(outbound, &envelope),
        Err(error) => tracing::warn!(%error, "unencodable event"),
    }
}

/// Replays run here rather than on the answering task, so no live update can
/// overtake the history it continues. An event a replay already reflects is
/// dropped, by the number [`Backend::replay`] returns with it.
pub(super) async fn forward(
    backend: Arc<impl Backend>,
    mut events: LiveEvents,
    mut requests: mpsc::UnboundedReceiver<ReplayRequest>,
    (mut holds, mut pace, accounts, mut delivering): (
        Holds,
        Pace,
        AccountsFeed,
        watch::Receiver<Delivery>,
    ),
    Questioning {
        mut activity,
        asked,
    }: Questioning,
    Closing {
        cut,
        mut notices,
        mut link,
        _forwarding,
    }: Closing,
    outbound: Outbox,
) {
    let mut follower = StateFollower::default();
    let mut known_active = ActiveSessions::default();
    let mut following_activity = true;
    let mut behind = questions::Behind::default();
    let mut replayed_through: HashMap<String, Coverage> = HashMap::new();
    let mut owed: Option<(Event, u64)> = None;
    let mut held: Held<Judged> = Held::default();
    let mut answering = true;
    let mut cutting = cut.is_some();
    let mut cut = cut.unwrap_or_else(|| watch::channel(Cut::Open).1);
    let mut watching_link = link.is_some();
    if let Some(link) = link.as_mut() {
        let now = link.borrow_and_update().clone();
        if now != UpstreamLink::live() {
            say_link(&*backend, &delivering, &outbound, &now);
        }
    }
    loop {
        let state = owed
            .take_if(|_| !pace.is_paused())
            .map(|(state, number)| (state, None, number, None));
        if !deliver(&delivering, &mut held, &replayed_through, &outbound, state) {
            return;
        }
        send_all(&outbound, behind.released(!held.is_empty()));
        tokio::select! {
            biased;
            cut = cut_as(&mut cut), if cutting => match cut {
                Ok(cut) => return stop(cut, &delivering, &outbound),
                Err(_) => cutting = false,
            },
            changed = delivering.changed(), if answering => answering = changed.is_ok(),
            changed = next_link(&mut link), if watching_link => match changed {
                Some(now) => say_link(&*backend, &delivering, &outbound, &now),
                None => watching_link = false,
            },
            Some(notice) = next_notice(&mut notices) => notify(&outbound, notice),
            changed = activity.changed(), if following_activity => {
                following_activity = changed.is_ok();
                let now = activity.borrow_and_update().clone();
                let (gained, lost) = questions::Asked::changes(&known_active, &now);
                known_active = now;
                let mut asking = Vec::new();
                for session_id in lost {
                    asking.extend(locked(&asked).deactivated(&session_id));
                }
                for session_id in gained {
                    let pending = backend.pending_questions(&session_id).await;
                    asking.extend(locked(&asked).activated(&pending));
                }
                send_all(&outbound, behind.after(asking, !held.is_empty()));
            }
            step = pace.next() => pace.take(step, events.waiting()),
            request = requests.recv() => {
                let Some(request) = request else { return };
                let delivery = delivering.borrow().clone();
                replay(&*backend, request, &delivery, &events, &mut replayed_through, &outbound).await;
            }
            received = events.recv(), if !pace.is_paused() => match received {
                Ok(Numbered { number, emitted: (event, seq), via }) => {
                    pace.take_asked(events.waiting());
                    if let Some(cut) = wait_out_unless_cut(&mut holds, &mut cut, cutting).await {
                        return stop(cut, &delivering, &outbound);
                    }
                    owed = follower
                        .follow(&event)
                        .filter(|state| !replayed(&replayed_through, state, number))
                        .map(|state| (state, number));
                    let resolved = Question::resolved_by(&event);
                    let asking = locked(&asked).follow(&event, &activity.borrow());
                    if event.topic() == Some(Topic::Accounts) {
                        accounts.deliver(seq, || emit(&outbound, event, seq));
                    } else if !deliver(&delivering, &mut held, &replayed_through, &outbound, Some((event, seq, number, via))) {
                        return;
                    }
                    let holding = !held.is_empty();
                    send_all(&outbound, behind.released(holding));
                    send_all(&outbound, behind.after(asking, holding));
                    pace.forwarded(resolved.as_ref());
                }
                // A relay that lagged ends its feed, so `Closed` loses events as `Lagged`
                // does, and the client must resync either way.
                Err(broadcast::error::RecvError::Lagged(_) | broadcast::error::RecvError::Closed) => {
                    outbound.overflow();
                    return;
                }
            },
        }
        if outbound.is_closed() {
            return;
        }
    }
}

fn notify(outbound: &Outbox, notice: Notice) {
    match notice {
        Notice::Send { envelope, taken } => {
            if queue(outbound, &envelope)
                && let Some(taken) = taken
            {
                let _ = taken.send(());
            }
        }
        Notice::Close => outbound.overflow(),
    }
}

/// How a connection's forwarder stops, and what it forwards besides events.
#[derive(Default)]
pub(super) struct Closing {
    pub(super) cut: Option<watch::Receiver<Cut>>,
    pub(super) notices: Option<mpsc::UnboundedReceiver<Notice>>,
    pub(super) link: Option<watch::Receiver<UpstreamLink>>,
    pub(super) _forwarding: Option<oneshot::Sender<()>>,
}

/// Every event queued before a state is read is older than it, so a state replay reflects
/// `queued` at least.
pub(super) async fn replay(
    backend: &impl Backend,
    ReplayRequest {
        session_id,
        replaying,
        held,
        go,
        done,
    }: ReplayRequest,
    delivery: &Delivery,
    events: &LiveEvents,
    replayed_through: &mut HashMap<String, Coverage>,
    outbound: &Outbox,
) {
    let _ = held.send(());
    if go.await != Ok(true) {
        return;
    }
    let queued = events.queued_through();
    let sent = match replaying {
        Replaying::History => backend.replay(&session_id).await,
        Replaying::State => backend
            .current_state(&session_id)
            .await
            .map(|(state, through)| {
                let through = through.max(queued.unwrap_or(0));
                Replayed {
                    events: state,
                    state_through: through,
                    transcript_through: 0,
                }
            }),
    };
    let written = match sent {
        Ok(Replayed {
            events,
            state_through,
            transcript_through,
        }) => {
            let events = events
                .into_iter()
                .map(|event| delivery.shaped(event))
                .collect();
            if write_replay(outbound, events).await {
                let coverage = replayed_through.entry(session_id).or_default();
                coverage.state = coverage.state.max(state_through);
                coverage.transcript = coverage.transcript.max(transcript_through);
                Ok(())
            } else {
                Err(RpcError::internal_error(
                    "the replay was cut short: the connection is closing",
                ))
            }
        }
        Err(error) => Err(error),
    };
    let _ = done.send(written);
}

pub(super) fn stop(cut: Cut, delivering: &watch::Receiver<Delivery>, outbound: &Outbox) {
    let wanted = cut == Cut::Stopping && delivering.borrow().wants(None, None);
    if wanted {
        say_stopping(outbound);
    }
}

/// Waits out the snapshot holds, unless the connection is cut first: what a hold keeps back
/// is dropped with the snapshot.
pub(super) async fn wait_out_unless_cut(
    holds: &mut Holds,
    cut: &mut watch::Receiver<Cut>,
    cutting: bool,
) -> Option<Cut> {
    if cutting {
        tokio::select! {
            biased;
            Ok(cut) = cut_as(cut) => return Some(cut),
            () = holds.wait_out() => return None,
        }
    }
    holds.wait_out().await;
    None
}

pub(super) async fn cut_as(cut: &mut watch::Receiver<Cut>) -> Result<Cut, watch::error::RecvError> {
    cut.wait_for(|cut| *cut != Cut::Open).await.map(|cut| *cut)
}

/// Never resolves once the notices end, or when there are none.
pub(super) async fn next_notice(
    notices: &mut Option<mpsc::UnboundedReceiver<Notice>>,
) -> Option<Notice> {
    let Some(receiver) = notices.as_mut() else {
        return std::future::pending().await;
    };
    let notice = receiver.recv().await;
    if notice.is_none() {
        *notices = None;
        return std::future::pending().await;
    }
    notice
}

/// Never resolves when there is no link to read; `None` once the translator is gone.
async fn next_link(link: &mut Option<watch::Receiver<UpstreamLink>>) -> Option<UpstreamLink> {
    let Some(receiver) = link.as_mut() else {
        return std::future::pending().await;
    };
    receiver.changed().await.ok()?;
    Some(receiver.borrow_and_update().clone())
}

fn say_link(
    backend: &impl Backend,
    delivering: &watch::Receiver<Delivery>,
    outbound: &Outbox,
    now: &UpstreamLink,
) {
    if !delivering.borrow().wants(None, None) {
        return;
    }
    let mut identity = backend.identity();
    identity.link = now.link;
    identity.reason.clone_from(&now.reason);
    let changed = Event::BackendChanged(BackendChangedNotification { backend: identity });
    match changed.into_envelope() {
        Ok(envelope) => send(outbound, &envelope),
        Err(error) => tracing::warn!(?error, "the link notice did not encode"),
    }
}

pub(super) fn say_stopping(outbound: &Outbox) {
    match Event::ServerStopping(ServerStoppingNotification {}).into_envelope() {
        Ok(envelope) => send(outbound, &envelope),
        Err(error) => tracing::warn!(?error, "the stopping notice did not encode"),
    }
}

/// The last [`Numbered`] a session's resumes reflect: of its state and usage, which every
/// resume sends, and of its transcript, which only a replay from the start sends.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Coverage {
    state: u64,
    transcript: u64,
}

pub(super) fn replayed(
    replayed_through: &HashMap<String, Coverage>,
    event: &Event,
    number: u64,
) -> bool {
    let Some(coverage) = reflected(event).and_then(|session_id| replayed_through.get(session_id))
    else {
        return false;
    };
    let through = if is_reading(event) {
        coverage.state
    } else {
        coverage.transcript
    };
    number <= through
}

/// An event, its `seq`, its number in send order, and the root session it reaches `via`.
pub(super) type Judged = (Event, Option<Seq>, u64, Option<String>);

/// Sends what the connection's [`Delivery`] now claims of the held events, then sends, holds
/// or drops `event`. `false` once the connection is closed for holding more than it may fall
/// behind by.
pub(super) fn deliver(
    delivering: &watch::Receiver<Delivery>,
    held: &mut Held<Judged>,
    replayed_through: &HashMap<String, Coverage>,
    outbound: &Outbox,
    event: Option<Judged>,
) -> bool {
    // Held across the sends, so a set-up or a close settling waits until they are queued.
    let delivery = delivering.borrow();
    let verdict = |(event, seq, number, via): &Judged| {
        if replayed(replayed_through, event, *number) {
            Verdict::Drop
        } else {
            delivery.judge(event, *seq, *number, via.as_deref())
        }
    };
    for (event, seq, ..) in held.release(verdict) {
        emit(outbound, delivery.shaped(event), seq);
    }
    let Some(event) = event else {
        return true;
    };
    match verdict(&event) {
        Verdict::Deliver => {
            let (event, seq, ..) = event;
            emit(outbound, delivery.shaped(event), seq);
        }
        Verdict::Hold if held.hold(event).is_err() => {
            outbound.overflow();
            return false;
        }
        _ => {}
    }
    true
}

/// Waits on the queue rather than overflowing it: a history may be longer than the queue.
/// One that did not fit is waited out too, since what follows it is bounded by the queue.
/// `false` when an event did not encode or the queue closed before the whole history was in it.
pub(super) async fn write_replay(outbound: &Outbox, history: Vec<Event>) -> bool {
    let overfills = history.len() > outbound.queue.capacity();
    for event in history {
        let line = match event
            .into_envelope()
            .map_err(anyhow::Error::from)
            .and_then(|envelope| encode_message(&envelope))
        {
            Ok(line) => Outbound::Line(line),
            Err(error) => {
                tracing::warn!("{error:#}; closing the connection");
                Outbound::Close
            }
        };
        let closing = matches!(line, Outbound::Close);
        if outbound.queue.send(line).await.is_err() || closing {
            return false;
        }
    }
    !overfills || outbound.queue.reserve_many(OUTBOUND_DEPTH).await.is_ok()
}
