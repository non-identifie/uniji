//! The task that feeds one session's prompts to its agent, one turn at a time.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use agent_client_protocol::v1::schema::ContentBlock;
use anyhow::Result;
use tokio::sync::mpsc;

use uniji_adapter_host::host_ack::HostAcks;
use uniji_protocol::entry::{self, lift_v1, v2};
use uniji_protocol::{
    entry::EntryId,
    event::Event,
    external_link::set_message_external_links,
    session::{
        SessionCommandsChangedNotification, SessionCost, SessionId, SessionUsageChangedNotification,
    },
};
use uniji_server::fold::{FoldUpdate, TurnState, handle_update, minted_message_id};
use uniji_server::own_turn::{UNPROMPTED_QUIET, ends_unprompted_turn};

use super::between_turns::{
    announce_unprompted_turn, end_own_turn, ends_own_turn, fold_between_turns, opens_own_turn,
};
use super::sink::DaemonSink;
use super::titles::{adopt_prompt_title, title_from};
use super::turn::{Inbox, asked, run_turn, take_in};
use super::unknown_updates::take_idle_unknown;
use crate::air_skill::SkillFile;
use crate::channel::{SessionChannel, TurnUpdate};
use crate::config::SessionConfig;
use crate::external_links::{self, Unmarked};
use crate::file_links::DEADLINE;
use crate::pending_steers::Progress;
use crate::session_file::{Transcript, record_config, record_prompt};
use crate::session_view::{publish_session_changed, settings_of};
use crate::state::{HandedPrompt, InheritedTurn, PromptTx, SharedState, TurnControl};
use crate::turn_signal::Signal;

/// What the session list keeps for one bound session: where prompts go in, and how the
/// turn they start is stopped.
pub(crate) struct Driver {
    pub(super) prompt_tx: PromptTx,
    pub(crate) turn: TurnControl,
}

/// Spawns the task that runs one turn per prompt, and hands back the channel
/// that feeds it.
pub(crate) fn drive_turns(
    session_id: SessionId,
    mut session: Box<dyn SessionChannel>,
    transcript: Arc<Transcript>,
    state: Arc<SharedState>,
    start: DriverStart,
) -> Driver {
    let (prompt_tx, prompts) = mpsc::unbounded_channel::<HandedPrompt>();
    let (steer_tx, steers) = mpsc::unbounded_channel::<HandedPrompt>();
    let mut inbox = Inbox::new(prompts, steers);
    // Taken before the session moves into the task, after which nothing outside can reach it.
    let cancel = session.cancel_handle();
    let routes = session.subagent_routes();
    let turn = TurnControl::new(Arc::new(AtomicUsize::new(0)), cancel, steer_tx)
        .queueing_calls(session.call_queue())
        .routing_subagents(routes);
    let driving = turn.clone();

    let DriverStart {
        acks,
        inherited_turn: mut inherited,
    } = start;
    if let Some(acks) = &acks {
        session.ack_to(acks);
    }
    // Before the task first runs: a retiring host's drain puts a session with no turn to sleep.
    if inherited.is_some() {
        turn.agent_started_alone();
    }
    if inherited == Some(InheritedTurn::Cancelled) {
        turn.inherit_cancel();
    }
    tokio::spawn(crate::session_file::keeping_writes(async move {
        if inherited.is_some() && crate::hooks::last_prompt_was_a_hooks(&transcript).await {
            driving.mark_hook_chain();
        }
        while let Some(mut prompt) = next_prompt(
            &session_id,
            &mut inbox,
            session.as_mut(),
            &transcript,
            &state,
            &driving,
            std::mem::take(&mut inherited),
        )
        .await
        {
            #[cfg(test)]
            state.stalls.hand_off.wait(&session_id).await;
            crate::needs_user_tool::clear(&state, &session_id).await;
            // A withdrawal took the reply and lowered the count already.
            let Some(reply) = driving.insert(&prompt.reply) else {
                continue;
            };
            // Held until the host has the prompt, so a restart never acks one no host holds.
            let delivering = state.shutdown.admitting();
            // Every sender gone means the session was closed or deleted:
            // the dropped `reply` answers the client -32800.
            if inbox.prompts.is_closed() || state.shutdown.is_draining() {
                drop(reply);
                driving.turn_ended();
                continue;
            }
            let title = title_from(&prompt);
            state.hooks.tell_of_start(&session_id, &mut prompt.prompt);
            let told_first = if prompt.recording.meta.contains_key(crate::hooks::HOOK_META) {
                Vec::new()
            } else {
                crate::side_chat::told_first(&state, &session_id).await
            };
            let id = record_handed(&state, &session_id, &transcript, &prompt).await;
            let message_id = minted_message_id(id);
            if let Some(title) = title {
                adopt_prompt_title(&session_id, &title, &state).await;
            }
            // A client that hung up drops its receiver; the prompt still runs.
            let _ = reply.send(Ok(message_id.clone().into()));
            crate::turn_notice::record_pending(&state, &session_id, &transcript).await;
            checkpoint_before(&state, &session_id, &message_id).await;
            crate::cursors::announce(&state, &session_id, Some(id)).await;
            let sink = DaemonSink {
                session_id: &session_id,
                transcript: &transcript,
                state: &state,
            };
            let handed: Vec<_> = told_first.into_iter().chain(prompt.prompt).collect();
            let outcome = run_turn(
                &sink,
                session.as_mut(),
                &handed,
                &mut inbox.steers,
                &mut inbox.own_turns,
                &driving,
                delivering,
            )
            .await;
            inbox.turn_ended = true;
            // The adapter's exit already ended this turn on the wire and answered the queue -32800.
            // `docs/protocol/prompt-turn.md` § An agent that exits
            if outcome.is_err() && driving.ended_by_teardown() {
                break;
            }
            crate::turn_signal::end(
                &state,
                &session_id,
                &transcript,
                &driving,
                Signal::Answered(outcome),
                || {
                    session.handled();
                },
            )
            .await;
        }
    }));

    Driver { prompt_tx, turn }
}

/// A failed checkpoint costs only a later `files` rewind to this prompt, which
/// is then refused, so the prompt is sent all the same.
async fn checkpoint_before(state: &SharedState, session_id: &str, message_id: &str) {
    let worktree = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| {
            entry
                .worktree
                .as_ref()
                .map(|worktree| worktree.path.clone())
        });
    let Some(worktree) = worktree else {
        return;
    };
    if let Err(error) = crate::checkpoint::take(
        &worktree,
        &crate::checkpoint::scratch_dir(&state.sessions_dir),
        session_id,
        message_id,
    )
    .await
    {
        tracing::warn!(%session_id, %message_id, %error, "no checkpoint before this prompt");
    }
}

/// One message holding a prompt's blocks in order, its media stored and linked; the agent is
/// still handed them inline. A `session_message` when another session sent it, else a
/// `user_message` with its external links marked.
async fn prompt_message(
    blocks: &[v2::ContentBlock],
    sender: Option<&uniji_server::sender::Sender>,
    extension_meta: &serde_json::Map<String, serde_json::Value>,
    state: &SharedState,
) -> impl FnOnce(EntryId) -> entry::EntryBody + use<> {
    let content: Vec<v2::ContentBlock> =
        crate::media::link_prompt_media(blocks, &state.sessions_dir)
            .await
            .into_iter()
            .filter(uniji_server::fold::is_kept_block)
            .collect();
    let sender = sender.map(|sender| sender.session_id.clone());
    let external = if sender.is_some() {
        Vec::new()
    } else {
        let message = Unmarked {
            text: joined_text(&content),
            claimed: Vec::new(),
        };
        let plugins = state.hooks.agent_plugins();
        let found = external_links::found_in(plugins, vec![message], DEADLINE).await;
        found.into_iter().next().unwrap_or_default()
    };
    let extension_meta = extension_meta.clone();
    move |id| {
        let message = v2::UserMessage::new(minted_message_id(id)).content(content);
        let mut body =
            entry::EntryBody::prompt(entry::with_meta_keys(message, extension_meta), sender);
        set_message_external_links(&mut body, &external);
        body
    }
}

fn joined_text(blocks: &[v2::ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            v2::ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect()
}

/// Records the message of a prompt the agent takes, with its key.
pub(crate) async fn record_handed(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    prompt: &HandedPrompt,
) -> EntryId {
    crate::message_hops::took(state, session_id, prompt.hops).await;
    let message = prompt_message(
        &prompt.recording.of(&prompt.prompt),
        prompt.sender.as_ref(),
        &prompt.recording.meta,
        state,
    )
    .await;
    record_prompt(state, session_id, transcript, prompt.key.as_ref(), message).await
}

/// The agents behind this daemon speak ACP v1.
pub(crate) fn lower_to_v1(
    prompt: &[v2::ContentBlock],
) -> Result<Vec<ContentBlock>, serde_json::Error> {
    prompt.iter().map(lift_v1).collect()
}

#[derive(Default)]
pub(crate) struct DriverStart {
    pub(crate) acks: Option<HostAcks>,
    /// A turn the previous daemon left running on the adapter host.
    pub(crate) inherited_turn: Option<InheritedTurn>,
}

/// Folds a change into a session's configuration and announces the result.
///
/// The mutation and the broadcast live together because the event carries the
/// *whole* set: read it separately and two changes landing close together can
/// each announce a set the other has already superseded, leaving clients on the
/// older one. The lock is dropped before publishing, as every other emitter on
/// this daemon does.
///
/// A session that has gone from under the update is not an error worth
/// surfacing — the agent is announcing something about a session the daemon no longer
/// lists, and there is nobody to tell.
pub(super) async fn publish_config(
    session_id: &str,
    state: &Arc<SharedState>,
    change: impl FnOnce(&mut SessionConfig),
) {
    if state.subagents.holds(session_id) {
        return crate::subagent_sessions::configure(state, session_id, change).await;
    }
    let row_moved = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let before = settings_of(&entry.config);
        change(&mut entry.config);
        record_config(state, session_id, &entry.config).await;
        before != settings_of(&entry.config)
    };

    if row_moved {
        publish_session_changed(state, &session_id.to_string()).await;
    }
}

pub(super) async fn publish_usage(
    session_id: &str,
    state: &Arc<SharedState>,
    used: u64,
    size: u64,
    cost: Option<SessionCost>,
) {
    let usage = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let Some(usage) = uniji_server::usage::changed(
            entry.usage.as_ref(),
            used,
            size,
            cost,
            crate::session_file::now_ms(),
        ) else {
            return;
        };
        entry.usage = Some(usage.clone());
        usage
    };
    state.publish(Event::SessionUsageChanged(
        SessionUsageChangedNotification {
            session_id: session_id.to_string(),
            usage,
        },
    ));
    publish_session_changed(state, &session_id.to_string()).await;
}

pub(super) async fn publish_commands(
    session_id: &str,
    state: &Arc<SharedState>,
    update: v2::AvailableCommandsUpdate,
) {
    let (adapter, cwd) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        entry
            .available_commands
            .clone_from(&update.available_commands);
        (entry.adapter.clone(), entry.cwd.clone())
    };
    if let Ok(mut record) = state.command_record.lock() {
        record.record(&adapter, cwd.as_deref(), &update.available_commands);
    }
    state.publish(Event::SessionCommandsChanged(
        SessionCommandsChangedNotification {
            session_id: session_id.to_string(),
            update,
        },
    ));
}

/// Waits for the next prompt, draining session updates that arrive while idle.
///
/// A turn's own loop stops reading the moment the prompt response lands, so
/// anything the agent sends *after* that would sit unread until the next turn —
/// and a session prompted once would never see it at all. `codex-acp@1.12.0`,
/// for one, sends the first prompt's text as the title
/// during the turn, then replaces it with a derived one 3.4s after `end_turn`,
/// with further updates at +12s, +33s and +55s. Only the first of those is
/// reachable from inside a turn.
///
/// It is also where a turn the agent starts **on its own** arrives, with no
/// `session/prompt` behind it: Claude Code, for one, wakes a session when a
/// background shell command exits and runs tool calls unasked. Its first output opens an
/// unprompted turn, folded and counted like a prompted one.
///
/// All three arms must stay cancel-safe or the `select!` silently drops
/// whichever it did not pick — today they are: `tokio::sync::mpsc::Receiver::recv`
/// documents it, [`AttachedSession::read_update`] awaits `futures` `next()` on
/// an unbounded receiver (`channel.rs`), and the timer holds nothing. Swapping
/// either of the first two for a future that buffers mid-poll would lose
/// prompts or output with nothing to show for it.
///
/// [`AttachedSession::read_update`]: crate::channel::AttachedSession
pub(crate) async fn next_prompt(
    session_id: &SessionId,
    inbox: &mut Inbox,
    session: &mut dyn SessionChannel,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
    turns: &TurnControl,
    inherited_turn: Option<InheritedTurn>,
) -> Option<HandedPrompt> {
    let sink = DaemonSink {
        session_id,
        transcript,
        state,
    };
    if inherited_turn.is_some() {
        announce_unprompted_turn(session_id, state).await;
    }
    let mut unprompted = inherited_turn.map(|_| TurnState::default());
    let mut inherited = inherited_turn == Some(InheritedTurn::Prompted);
    let mut was_unprompted = unprompted.is_some();
    loop {
        if unprompted.is_none() {
            inbox.turn_ended |= was_unprompted;
            if let Some(prompt) = inbox.next_after_a_turn() {
                return Some(prompt);
            }
        }
        was_unprompted = unprompted.is_some();
        tokio::select! {
            // Prompts before idle updates, so a chattering adapter cannot starve one.
            biased;
            // Ahead of the prompts, which the same exit closes: it ended this turn already.
            () = turns.gone(), if unprompted.is_some() => (unprompted, inherited) = (None, false),
            prompt = inbox.prompts.recv(), if inbox.waiting.is_none() => match prompt {
                // Held while the agent's own turn runs, or the rest of that turn would fold under a
                // user message it never answered.
                Some(prompt) if unprompted.is_some() => inbox.waiting = Some(prompt),
                prompt => {
                    if unprompted.take().is_some() {
                        end_own_turn(session_id, transcript, state, turns, Signal::Inferred).await;
                    }
                    return prompt;
                }
            },
            // After the prompts: a steer sent while one waits for its turn joins that turn.
            progress = inbox.steers.progress() => match progress {
                Progress::Waiting(steer) if unprompted.is_none() => return Some(*steer),
                progress => {
                    inbox.steers.advance(progress, &sink, turns, unprompted.as_mut()).await;
                    if inbox.steers.has_missed() && unprompted.take().is_some() {
                        inherited = false;
                        end_own_turn(session_id, transcript, state, turns, Signal::Inferred).await;
                    }
                }
            },
            update = session.read_update() => match update {
                Ok(TurnUpdate::Notification(notification)) => {
                    let (notification, failure, settles_ended_task) = take_in(&sink, notification).await;
                    let skill = SkillFile::named_by(&notification.update);
                    let ends = inbox.own_turns.infers_end() && ends_unprompted_turn(&notification.update);
                    let update = FoldUpdate::from(notification.update);
                    if unprompted.is_none() && opens_own_turn(&sink, inbox.own_turns, turns, &update, settles_ended_task).await {
                        unprompted = Some(TurnState::default());
                    }
                    if let Some(turn) = unprompted.as_mut() {
                        if let Some(failure) = failure {
                            turn.interpose(failure);
                        }
                        let ends = ends_own_turn(&sink, turns, &update, ends, settles_ended_task).await;
                        handle_update(&sink, update, turn).await;
                        if ends {
                            unprompted = None;
                            inherited = false;
                            end_own_turn(session_id, transcript, state, turns, Signal::Inferred).await;
                        }
                    } else {
                        fold_between_turns(&sink, update, settles_ended_task).await;
                    }
                    if let Some(skill) = skill {
                        skill.attach(&sink).await;
                    }
                    session.handled();
                }
                Ok(TurnUpdate::Unknown(update)) => {
                    take_idle_unknown(&sink, &mut inbox.own_turns, turns, &mut unprompted, inherited, update).await;
                    session.handled();
                }
                Ok(TurnUpdate::Asked { call, applied }) => asked(&sink, &call, unprompted.as_mut(), applied).await,
                // A child's work is the background work it is counted as: it opens no turn of the root's.
                Ok(TurnUpdate::Child(child)) => { crate::air_subagents::fold_child(state, &sink, child).await; session.handled(); }
                Ok(TurnUpdate::HandedOver(outcome)) if inherited => {
                    inherited = false;
                    unprompted = None;
                    end_own_turn(session_id, transcript, state, turns, Signal::Answered(outcome)).await;
                    session.handled();
                }
                // A boundary with no prompt in flight is dropped: ending a turn here would lower a
                // count no prompt raised.
                Ok(_) => session.handled(),
                // Not closed: the adapter's death already ends every turn it held (`adapter.rs`).
                Err(err) => {
                    tracing::debug!(%session_id, %err, "idle session update stream ended");
                    return inbox.next_without_an_agent().await;
                }
            },
            // Each pass arms a fresh quiet window, so an answered ask gives the agent a full one.
            () = turns.next_ask_settled(), if unprompted.is_some() => {}
            () = tokio::time::sleep(UNPROMPTED_QUIET), if unprompted.is_some() && !inherited && inbox.own_turns.infers_end() => {
                // An agent waiting on a person, or compacting (silent 90 s or more), is silent, not
                // done. Read here: the guard misses a cancel sent mid-wait.
                if state.blocks_turn(session_id) || (turns.is_upkeep() && !turns.cancel_sent()) {
                    continue;
                }
                tracing::info!(%session_id, "closing an unprompted turn that went quiet");
                unprompted = None;
                end_own_turn(session_id, transcript, state, turns, Signal::Quiet).await;
            }
        }
    }
}
