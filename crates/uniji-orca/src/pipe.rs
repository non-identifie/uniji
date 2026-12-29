//! The translator in this process, for a native client that embeds it.

use uniji_server::pipe::{self, OpenError, Pipe};

use crate::client::ConnectError;
use crate::hub::Hub;
use crate::pairing::{Pairing, PairingError};

/// A translator in this process, serving one client over the returned pipe, for the host the
/// `orca://pair` link names. It runs on the caller's tokio runtime until the pipe is dropped.
///
/// # Errors
///
/// [`OpenError::Refused`] for a link that no longer pairs, a revoked token or a host key that
/// changed, each of which a person answers by pairing again; [`OpenError::Unreachable`] when
/// nothing answers; [`OpenError::Failed`] for a host this crate does not speak.
pub async fn open_pipe(link: &str) -> Result<Pipe, OpenError> {
    let pairing = Pairing::parse(link).map_err(|error| unpaired(&error))?;
    let hub = Box::pin(Hub::connect(&pairing))
        .await
        .map_err(|error| open_error(&error))?;
    Ok(pipe::serve(hub))
}

fn unpaired(error: &PairingError) -> OpenError {
    OpenError::Refused(format!(
        "the kept Orca pairing link does not read ({error})"
    ))
}

fn open_error(error: &ConnectError) -> OpenError {
    match error {
        ConnectError::Unauthorized { .. } | ConnectError::HostKeyMismatch { .. } => {
            OpenError::Refused(error.to_string())
        }
        ConnectError::Unreachable { .. } => OpenError::Unreachable(error.to_string()),
        _ => OpenError::Failed(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version::Incompatible;

    #[test]
    fn a_revoked_token_and_a_changed_key_are_refusals_that_leave_the_remedy_to_the_app() {
        for error in [
            ConnectError::Unauthorized {
                code: "unauthorized".into(),
            },
            ConnectError::HostKeyMismatch {
                pinned: "a".into(),
                found: "b".into(),
            },
        ] {
            assert!(
                matches!(open_error(&error), OpenError::Refused(reason) if !reason.contains("pair again"))
            );
        }
    }

    #[test]
    fn a_link_that_no_longer_reads_is_a_refusal_too() {
        assert!(matches!(
            unpaired(&PairingError::NotALink),
            OpenError::Refused(reason) if !reason.contains("pair again")
        ));
    }

    #[test]
    fn nothing_answering_is_unreachable_and_a_host_out_of_range_is_not_a_refusal() {
        assert!(matches!(
            open_error(&ConnectError::Unreachable {
                endpoint: "ws://desk:6768".into(),
                message: "refused".into(),
            }),
            OpenError::Unreachable(_)
        ));
        assert!(matches!(
            open_error(&ConnectError::Incompatible(Incompatible::Protocol(Some(4)))),
            OpenError::Failed(_)
        ));
    }
}
