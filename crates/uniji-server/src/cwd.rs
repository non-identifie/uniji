//! The working directory a request names.

use std::path::Path;

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::ListSessionsRequest;

/// ACP requires a session's `cwd` absolute. The connection loop does not check it: each
/// [`Backend`](crate::backend::Backend) refuses one that is not before asking what it fronts.
///
/// # Errors
///
/// `cwd_unavailable` when `cwd` is relative.
pub fn check_cwd(cwd: &Path) -> Result<(), RpcError> {
    if cwd.is_absolute() {
        return Ok(());
    }
    Err(RpcError::cwd_unavailable(
        cwd.display(),
        format!("cwd must be an absolute path: {}", cwd.display()),
        None,
    ))
}

/// `session/list`'s `cwd`, when it names one, under [`check_cwd`].
///
/// # Errors
///
/// `cwd_unavailable` when the request names a relative `cwd`.
pub fn check_list_sessions(params: &ListSessionsRequest) -> Result<(), RpcError> {
    params.cwd.as_ref().map_or(Ok(()), |cwd| check_cwd(&cwd.0))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn a_relative_list_cwd_is_refused() {
        let relative = ListSessionsRequest::new().cwd(PathBuf::from("work/project"));
        let refused = check_list_sessions(&relative).expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert!(check_list_sessions(&ListSessionsRequest::default()).is_ok());
    }
}
