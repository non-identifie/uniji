//! A Uniji `session/fork` as `hydra-acp/session/fork`.

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{ForkCapability, ForkHistory};

use crate::upstream::ForkServed;

pub(crate) fn grant(served: Option<ForkServed>) -> Option<ForkCapability> {
    let served = served?;
    let mut history = vec![ForkHistory::Verbatim];
    if served.synthesis {
        history.push(ForkHistory::Summary);
    }
    Some(ForkCapability::carrying(history))
}

/// Where the fork's history ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cut {
    /// No `messageId`: everything up to now.
    Now,
    /// After the turn of this hydra-named prompt, the one before the target.
    Through(String),
    /// Before the first prompt, which `forkAt` cannot name.
    Nothing,
}

/// The kind asked for where hydra can carry it, else hydra's own default,
/// synthesis, wherever it can hold the cut.
pub(crate) fn carried(
    grant: &ForkCapability,
    cut: &Cut,
    asked: Option<&ForkHistory>,
) -> ForkHistory {
    let copy_asked = asked == Some(&ForkHistory::Verbatim);
    if !copy_asked && *cut == Cut::Now && grant.history.contains(&ForkHistory::Summary) {
        ForkHistory::Summary
    } else {
        ForkHistory::Verbatim
    }
}

/// A [`Cut::Nothing`] asks for every turn: the caller then rewinds the fork
/// to none.
pub(crate) fn request(
    session_id: &str,
    history: &ForkHistory,
    cut: &Cut,
    cwd: Option<&str>,
) -> Result<Value, RpcError> {
    let mut params = match (history, cut) {
        (ForkHistory::Verbatim, Cut::Through(prompt)) => {
            json!({"sessionId": session_id, "mode": "verbatim", "forkAt": prompt})
        }
        (ForkHistory::Verbatim, Cut::Now | Cut::Nothing) => {
            json!({"sessionId": session_id, "mode": "verbatim"})
        }
        (ForkHistory::Summary, Cut::Now) => {
            json!({"sessionId": session_id, "mode": "synthesis"})
        }
        (ForkHistory::Summary, _) => {
            return Err(RpcError::fork_unsupported(
                session_id,
                "hydra's summary covers the whole session, not up to a prompt",
            ));
        }
        (other, _) => {
            return Err(RpcError::fork_unsupported(
                session_id,
                &format!("hydra carries no {other:?} fork"),
            ));
        }
    };
    if let Some(cwd) = cwd {
        params["cwd"] = json!(cwd);
    }
    Ok(params)
}

#[cfg(test)]
mod tests {
    use insta::assert_json_snapshot;

    use super::*;
    use crate::snapshot;

    fn refused(result: Result<Value, RpcError>) -> bool {
        result.is_err_and(|error| error.is_fork_unsupported())
    }

    #[test]
    fn hydra_grants_a_copy_and_a_summary_when_it_synthesises() {
        assert_eq!(grant(None), None);
        assert_eq!(
            grant(Some(ForkServed { synthesis: false })).map(|grant| grant.history),
            Some(vec![ForkHistory::Verbatim])
        );
        assert_eq!(
            grant(Some(ForkServed { synthesis: true })).map(|grant| grant.history),
            Some(vec![ForkHistory::Verbatim, ForkHistory::Summary])
        );
    }

    #[test]
    fn a_fork_from_before_a_prompt_is_a_copy() {
        let both = grant(Some(ForkServed { synthesis: true })).expect("granted");
        let copy = grant(Some(ForkServed { synthesis: false })).expect("granted");
        assert_eq!(carried(&both, &Cut::Now, None), ForkHistory::Summary);
        assert_eq!(carried(&copy, &Cut::Now, None), ForkHistory::Verbatim);
        for cut in [Cut::Through("m1".into()), Cut::Nothing] {
            assert_eq!(carried(&both, &cut, None), ForkHistory::Verbatim);
        }
    }

    #[test]
    fn a_preferred_kind_is_carried_where_hydra_can() {
        let both = grant(Some(ForkServed { synthesis: true })).expect("granted");
        let copy = grant(Some(ForkServed { synthesis: false })).expect("granted");
        let (verbatim, summary) = (ForkHistory::Verbatim, ForkHistory::Summary);
        assert_eq!(carried(&both, &Cut::Now, Some(&verbatim)), verbatim);
        assert_eq!(carried(&both, &Cut::Now, Some(&summary)), summary);
        assert_eq!(carried(&copy, &Cut::Now, Some(&summary)), verbatim);
        assert_eq!(
            carried(&both, &Cut::Through("m1".into()), Some(&summary)),
            verbatim
        );
    }

    #[test]
    fn a_copy_keeps_through_the_prompt_before_its_target() {
        let verbatim = ForkHistory::Verbatim;
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!([
            request("s", &verbatim, &Cut::Through("m1".into()), None).expect("sent"),
            request("s", &verbatim, &Cut::Now, Some("/work")).expect("sent"),
            request("s", &verbatim, &Cut::Nothing, None).expect("sent"),
        ]);
    }

    #[test]
    fn a_summary_is_of_the_whole_session_only() {
        let summary = ForkHistory::Summary;
        assert_eq!(
            request("s", &summary, &Cut::Now, None).expect("sent"),
            json!({"sessionId": "s", "mode": "synthesis"})
        );
        assert!(refused(request(
            "s",
            &summary,
            &Cut::Through("m1".into()),
            None
        )));
        assert!(refused(request("s", &summary, &Cut::Nothing, None)));
        assert!(refused(request(
            "s",
            &ForkHistory::Context,
            &Cut::Now,
            None
        )));
    }
}
