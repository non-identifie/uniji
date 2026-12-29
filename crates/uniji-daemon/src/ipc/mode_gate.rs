//! A session's tools reaching a session in a mode that asks less than its own, or putting one in
//! such a mode: held on the caller's card until the person allows it.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::RpcError;
use uniji_protocol::daemon::{AskModeRequest, AskModeResponse};
use uniji_protocol::mode_risk::{ModeRisk, current_mode};
use uniji_protocol::session::SessionId;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigKind, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue,
};

use super::dispatch::encode_result;
use crate::archive_tool::token_session;
use crate::session_home::{self, Home};
use crate::state::SharedState;

/// The ids backends give the option holding the mode.
const MODE_OPTIONS: [&str; 4] = ["mode", "permissionMode", "autoApprove", "agent"];

/// Options whose values are free names, which can spell a listed mode: a branch called `build`.
const NAMED_OPTIONS: [&str; 2] = ["model", "branch"];

/// Which value is the mode is the agent's to say once the session exists, so a value counts
/// when a backend gives its option to the mode, or when it is listed as acting without asking
/// and is no free name, and the riskiest wins.
pub(super) fn asked_mode(starting: &[InitialSessionConfigOption]) -> Option<(ModeRisk, String)> {
    starting
        .iter()
        .filter_map(|option| match &option.value {
            SessionConfigOptionValue::Id { value } => {
                let id = &*value.0;
                let option = &*option.config_id.0;
                let risk = if MODE_OPTIONS.contains(&option) {
                    ModeRisk::of_target(id)
                } else if NAMED_OPTIONS.contains(&option) {
                    return None;
                } else {
                    // An effort can be `default`, which is a listed mode too.
                    ModeRisk::listed(id).filter(|risk| *risk > ModeRisk::Asks)?
                };
                Some((risk, id.to_string()))
            }
            _ => None,
        })
        .max_by_key(|(risk, _)| *risk)
}

/// The mode `set` puts a session holding `options` in: its option of category `mode`, else what
/// [`asked_mode`] reads in one whose category says nothing.
pub(super) fn mode_set(
    options: &[SessionConfigOption],
    set: &InitialSessionConfigOption,
) -> Option<(ModeRisk, String)> {
    use SessionConfigOptionCategory::{Mode, Model, ModelConfig, ThoughtLevel};
    let category = options
        .iter()
        .find(|option| option.config_id == set.config_id)
        .and_then(|option| option.category.as_ref());
    match (category, &set.value) {
        (Some(Model | ModelConfig | ThoughtLevel), _) => None,
        (Some(Mode), SessionConfigOptionValue::Id { value }) => {
            Some((ModeRisk::of_target(&value.0), value.to_string()))
        }
        (_, SessionConfigOptionValue::Boolean { value: true })
            if MODE_OPTIONS.contains(&&*set.config_id.0) =>
        {
            Some((ModeRisk::Unguarded, set.config_id.to_string()))
        }
        _ => asked_mode(std::slice::from_ref(set)),
    }
}

/// The mode `options` hold: the `mode` category's, else the one under a backend's own id for it,
/// since AHP's options carry no category.
fn mode_in(options: &[SessionConfigOption]) -> Option<&str> {
    current_mode(options).or_else(|| {
        options
            .iter()
            .filter(|option| MODE_OPTIONS.contains(&&*option.config_id.0))
            .find_map(|option| match &option.kind {
                SessionConfigKind::Select(select) => Some(&*select.current_value.0),
                _ => None,
            })
    })
}

/// Options declaring no mode rank as asking.
fn ranked(
    options: &[SessionConfigOption],
    rank: impl FnOnce(&str) -> ModeRisk,
) -> (ModeRisk, String) {
    mode_in(options).map_or_else(
        || (ModeRisk::Asks, "its default".to_string()),
        |mode| (rank(mode), mode.to_string()),
    )
}

/// `None` for a session the daemon does not hold.
async fn held_mode(
    state: &SharedState,
    session_id: &SessionId,
    rank: impl FnOnce(&str) -> ModeRisk,
) -> Option<(ModeRisk, String)> {
    let sessions = state.sessions.lock().await;
    Some(ranked(&sessions.get(session_id)?.config.presented(), rank))
}

/// The mode a message to `session_id` finds at `home`, `None` for a session nobody lists.
pub(super) async fn recipient_mode(
    state: &SharedState,
    session_id: &SessionId,
    home: &Home,
) -> Result<Option<(ModeRisk, String)>, RpcError> {
    Ok(match home {
        Home::Own { .. } => held_mode(state, session_id, ModeRisk::of_target).await,
        Home::Relayed(server, _) => Some(ranked(
            &session_home::config_options(state, server, session_id).await?,
            ModeRisk::of_target,
        )),
        Home::Unlisted => None,
    })
}

/// A mode asking less than the caller's, or one the daemon does not know, is put to the person
/// on the caller's card.
pub(super) async fn allow_mode(
    state: &Arc<SharedState>,
    caller: &SessionId,
    asked: Option<(ModeRisk, String)>,
    what: impl FnOnce(&str) -> String,
) -> Result<(), RpcError> {
    let Some((risk, mode)) = asked else {
        return Ok(());
    };
    let held = held_mode(state, caller, ModeRisk::of).await;
    if risk <= held.map_or(ModeRisk::Asks, |(held, _)| held) {
        return Ok(());
    }
    let title = what(&mode);
    let description = if risk > ModeRisk::Asks && ModeRisk::listed(&mode).is_none() {
        format!("The daemon does not know what a session in {mode} mode asks approval for.")
    } else {
        format!("A session in {mode} mode asks for approval less than this session does.")
    };
    if crate::acp::ask_person(state, caller.clone(), title.clone(), description).await {
        Ok(())
    } else {
        Err(RpcError::invalid_request(format!(
            "the user did not allow it: {title}"
        )))
    }
}

pub(super) fn start_in(mode: &str) -> String {
    format!("Start a session in {mode} mode")
}

/// Nobody is asked when a scheduled start fires, so it asks when it is scheduled.
pub(super) async fn ask_mode(
    params: AskModeRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = token_session(state, &params.token)?;
    allow_mode(state, &caller, asked_mode(&params.config_options), |mode| {
        format!("Schedule a session in {mode} mode")
    })
    .await?;
    encode_result(&AskModeResponse {})
}

#[cfg(test)]
mod tests {
    use uniji_protocol::mode_risk::ModeRisk;
    use uniji_protocol::session_options::{
        SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOption,
    };

    use super::ranked;

    fn select(id: &'static str, value: &'static str) -> SessionConfigOption {
        SessionConfigOption::select(
            id,
            id,
            value,
            vec![SessionConfigSelectOption::new(value, value)],
        )
    }

    #[test]
    fn a_recipient_s_mode_is_read_under_a_backend_s_own_option_when_none_is_categorised() {
        let of = |options: &[SessionConfigOption]| ranked(options, ModeRisk::of_target);
        let mode = select("mode", "plan").category(SessionConfigOptionCategory::Mode);

        assert_eq!(
            of(&[
                select("model", "auto"),
                select("autoApprove", "autoApprove")
            ]),
            (ModeRisk::Unguarded, "autoApprove".to_string())
        );
        assert_eq!(
            of(&[select("agent", "persona"), mode]),
            (ModeRisk::Guarded, "plan".to_string())
        );
        assert_eq!(
            of(&[select("model", "auto")]),
            (ModeRisk::Asks, "its default".to_string())
        );
    }
}
