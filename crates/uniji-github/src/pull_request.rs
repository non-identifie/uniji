//! A pull request, named by its URL.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// One pull request. GitHub reads an owner and a repository in any case, so both are kept in
/// lower case, the default port is dropped, and two spellings of one URL are equal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PullRequest {
    host: String,
    owner: String,
    repo: String,
    number: u64,
}

/// A text that is no pull request's URL.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("`{0}` is not a pull request's URL, as https://github.com/<owner>/<repo>/pull/<number>")]
pub struct NotAPullRequest(String);

impl PullRequest {
    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    pub(crate) fn owner(&self) -> &str {
        &self.owner
    }

    pub(crate) fn repo(&self) -> &str {
        &self.repo
    }

    pub(crate) fn number(&self) -> u64 {
        self.number
    }
}

impl FromStr for PullRequest {
    type Err = NotAPullRequest;

    /// Takes the URL of any page of the pull request, such as its `/files`.
    fn from_str(text: &str) -> Result<Self, NotAPullRequest> {
        read(text).ok_or_else(|| NotAPullRequest(text.to_string()))
    }
}

fn read(text: &str) -> Option<PullRequest> {
    let path = text.strip_prefix("https://")?;
    let path = path.split(['?', '#']).next()?;
    let mut parts = path.split('/');
    let mut name = || {
        parts
            .next()
            .filter(|part| {
                !part.is_empty()
                    && part
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || "-_.:".contains(c))
            })
            .map(str::to_ascii_lowercase)
    };
    let (mut host, owner, repo) = (name()?, name()?, name()?);
    if let Some(bare) = host.strip_suffix(":443") {
        host = bare.to_string();
    }
    if parts.next()? != "pull" {
        return None;
    }
    let number = parts.next()?;
    if !number.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some(PullRequest {
        host,
        owner,
        repo,
        number: number.parse().ok().filter(|number| *number > 0)?,
    })
}

impl fmt::Display for PullRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            host,
            owner,
            repo,
            number,
        } = self;
        write!(f, "https://{host}/{owner}/{repo}/pull/{number}")
    }
}

impl From<PullRequest> for String {
    fn from(pull_request: PullRequest) -> Self {
        pull_request.to_string()
    }
}

impl TryFrom<String> for PullRequest {
    type Error = NotAPullRequest;

    fn try_from(text: String) -> Result<Self, NotAPullRequest> {
        text.parse()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_spelling_of_one_pull_request_is_equal() {
        let plain: PullRequest = "https://github.com/o/r/pull/12".parse().expect("reads");
        for other in [
            "https://github.com/O/R/pull/12",
            "https://github.com:443/o/r/pull/12",
            "https://github.com/o/r/pull/12/files",
            "https://github.com/o/r/pull/12#issuecomment-1",
            "https://github.com/o/r/pull/12?w=1",
        ] {
            assert_eq!(other.parse(), Ok(plain.clone()), "{other}");
        }
        assert_eq!(plain.to_string(), "https://github.com/o/r/pull/12");
    }

    #[test]
    fn what_names_no_pull_request_is_refused() {
        for text in [
            "",
            "o/r#12",
            "http://github.com/o/r/pull/12",
            "https://github.com/o/r/issues/12",
            "https://github.com/o/r/pull/new/branch",
            "https://github.com/o/r/pull/0",
            "https://github.com/o/r/pull/+3",
            "https://github.com/o/r/pull/",
            "https://github.com//r/pull/1",
        ] {
            assert!(text.parse::<PullRequest>().is_err(), "{text}");
        }
    }
}
