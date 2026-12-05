//! What `_sh.uniji/directory/list` refuses before anything resolves the path.

use std::path::Path;

use uniji_protocol::envelope::RpcError;

/// Refuses a relative `path`, which would resolve against wherever the server
/// runs — a place the client cannot know.
///
/// # Errors
///
/// [`not_absolute`]'s refusal when `path` is relative.
pub fn admit(path: &Path) -> Result<(), RpcError> {
    if path.is_absolute() {
        Ok(())
    } else {
        Err(not_absolute(path))
    }
}

/// The invalid-params refusal, reason `notAbsolute`, naming `path`.
#[must_use]
pub fn not_absolute(path: &Path) -> RpcError {
    RpcError::not_absolute(path.display())
}

#[cfg(test)]
mod tests {
    use uniji_protocol::envelope::error_code;

    use super::*;

    #[test]
    fn a_relative_path_is_invalid_params_naming_it() {
        let refused = admit(Path::new("work/project")).expect_err("refused");

        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert_eq!(refused.reason(), Some("notAbsolute"));
        assert_eq!(
            refused.data.as_ref().and_then(|data| data["path"].as_str()),
            Some("work/project")
        );
    }

    #[test]
    fn an_absolute_path_is_admitted() {
        assert!(admit(Path::new("/work/project")).is_ok());
    }
}
