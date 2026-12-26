use uniji_server::pipe::{self, OpenError, Pipe};

use crate::{Error, Hub, KNOWN_VERSION, Login};

/// A translator in this process, serving one client over the returned pipe.
/// It runs on the caller's tokio runtime until the pipe is dropped.
///
/// # Errors
/// Fails when the server cannot be reached, refuses the token, or is of a version not served.
pub async fn open_pipe(login: Login, accept_version: Option<String>) -> Result<Pipe, OpenError> {
    let hub = match accept_version.as_deref() {
        Some(accepted) => Hub::connect_accepting(login, accepted).await,
        None => Hub::connect(login).await,
    }
    .map_err(open_error)?;
    Ok(pipe::serve(hub))
}

fn open_error(error: Error) -> OpenError {
    match error {
        Error::TokenRefused => OpenError::Refused(error.to_string()),
        Error::Unreachable(reason) => OpenError::Unreachable(format!("{reason:#}")),
        Error::UnknownVersion { found } => OpenError::UnknownVersion {
            found,
            known: KNOWN_VERSION.to_string(),
        },
        Error::TooOld(too_old) => OpenError::TooOld(too_old),
        Error::Cleartext(cleartext) => OpenError::Cleartext(cleartext),
        Error::Unexpected { .. } => OpenError::Failed(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_token_is_a_refusal_so_the_client_can_offer_pairing_again() {
        assert!(matches!(
            open_error(Error::TokenRefused),
            OpenError::Refused(reason) if reason.contains("pair again")
        ));
    }

    #[test]
    fn an_unanswered_connect_is_unreachable_and_a_surprise_is_a_failure() {
        assert!(matches!(
            open_error(Error::Unreachable(anyhow::anyhow!("no route"))),
            OpenError::Unreachable(reason) if reason == "no route"
        ));
        assert!(matches!(
            open_error(Error::Unexpected {
                path: "/api/info".into(),
                status: 500,
                said: None,
            }),
            OpenError::Failed(_)
        ));
    }

    #[test]
    fn an_unknown_version_names_the_one_found_and_the_one_known() {
        assert!(matches!(
            open_error(Error::UnknownVersion {
                found: "9.0.0".into()
            }),
            OpenError::UnknownVersion { found, known } if found == "9.0.0" && known == KNOWN_VERSION
        ));
    }
}
