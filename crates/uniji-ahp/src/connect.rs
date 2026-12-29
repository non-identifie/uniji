use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use ahp::{Client, ClientConfig, ClientError, Transport};
use ahp_types::ROOT_RESOURCE_URI;
use ahp_types::commands::{AuthenticateParams, InitializeResult};
use ahp_types::errors::ahp_error_codes::{AUTH_REQUIRED, PERMISSION_DENIED};
use uniji_server::pipe::OpenError;

use crate::vscode::{Address, Registry};
use crate::ws::WebSocket;

/// The newest protocol version this build was read against.
pub const KNOWN_VERSION: &str = ahp_types::PROTOCOL_VERSION;

const OFFERED: [&str; 3] = ["1.1.0", "1.0.0", "0.9.0"];
pub(crate) const CLIENT_ID: &str = "uniji";

/// The protected resource the resource token is for, GitHub's API, which Copilot requires.
pub(crate) const GITHUB_RESOURCE: &str = "https://api.github.com";

/// Where a host listens: its URL, a `tkn=` query included when the host prints one, and the
/// GitHub token its agents' Copilot sign-in uses.
#[derive(Clone)]
pub struct Login {
    /// The URL dialled.
    pub url: String,
    /// The GitHub bearer token sent as `authenticate` for the one protected resource it is for.
    pub resource_token: Option<String>,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Login")
            .field("url", &without_token(&self.url))
            .field(
                "resource_token",
                &self.resource_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// `url` with the value of each `tkn=` query pair redacted.
fn without_token(url: &str) -> String {
    let Some((base, query)) = url.split_once('?') else {
        return url.to_string();
    };
    let query: Vec<&str> = query
        .split('&')
        .map(|pair| {
            if pair.starts_with("tkn=") {
                "tkn=<redacted>"
            } else {
                pair
            }
        })
        .collect();
    format!("{base}?{}", query.join("&"))
}

impl Login {
    /// `url` with `token` as its `tkn=` query, as a host prints it and VS Code's server reads it;
    /// an empty token leaves `url` as given.
    pub fn new(url: &str, token: &str) -> Self {
        let url = if token.is_empty() {
            url.to_string()
        } else {
            let joiner = if url.contains('?') { '&' } else { '?' };
            format!("{url}{joiner}tkn={}", encoded(token))
        };
        Self {
            url,
            resource_token: None,
        }
    }

    /// This login with `token` as the resource token; an empty one leaves none.
    #[must_use]
    pub fn with_resource_token(mut self, token: &str) -> Self {
        self.resource_token = Some(token.to_string()).filter(|token| !token.is_empty());
        self
    }
}

fn encoded(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(byte).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect()
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
/// Why a host could not be opened.
pub enum Error {
    #[error("{0}")]
    /// The host refused the credentials.
    Refused(String),
    #[error(transparent)]
    /// The host could not be reached, or its connection failed.
    Unreachable(anyhow::Error),
    #[error("the host speaks AHP {found}")]
    /// The host speaks a protocol version this build does not.
    UnknownVersion {
        /// The version the host chose.
        found: String,
    },
    #[error("{reason}")]
    /// A host that is looked up is not there, or cannot be used as it is: a later look may find
    /// one that can.
    Away {
        /// Why, for a person.
        reason: String,
        /// Nothing is wrong: the program that runs the host is closed.
        closed: bool,
    },
    #[error("{0}")]
    /// Any other error the host answered.
    Unexpected(String),
}

impl From<Error> for OpenError {
    fn from(error: Error) -> Self {
        match error {
            Error::Refused(reason) => Self::Refused(reason),
            Error::Unreachable(reason) => Self::Unreachable(format!("{reason:#}")),
            Error::UnknownVersion { found } => Self::UnknownVersion {
                found,
                known: KNOWN_VERSION.to_string(),
            },
            Error::Away { reason, closed } => Self::Away { reason, closed },
            Error::Unexpected(reason) => Self::Failed(reason),
        }
    }
}

/// `url` with `/` as its path when it has none: the SDK's dial of a bare authority is
/// answered HTTP 400 by some hosts.
pub fn with_path(url: &str) -> String {
    let authority = url.find("://").map_or(0, |scheme| scheme + 3);
    match url[authority..].find(['/', '?', '#']) {
        Some(end) if url[authority + end..].starts_with('/') => url.to_string(),
        Some(end) => format!("{}/{}", &url[..authority + end], &url[authority + end..]),
        None => format!("{url}/"),
    }
}

/// Opens a new connection to the host, not yet initialized.
pub(crate) type Dial =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Client, Error>> + Send>> + Send + Sync>;

pub(crate) fn dialling(login: &Login) -> Dial {
    let url = with_path(&login.url);
    Arc::new(move || {
        let url = url.clone();
        Box::pin(async move { open(WebSocket::dial(&url).await?).await })
    })
}

/// Looks VS Code's host up in `registry` each time, since its socket and token change with each
/// start of VS Code.
pub(crate) fn looking_up(registry: Registry) -> Dial {
    Arc::new(move || {
        let registry = registry.clone();
        Box::pin(async move { dial_vscode(&registry).await.map_err(Error::away) })
    })
}

async fn dial_vscode(registry: &Registry) -> Result<Client, Error> {
    let host = registry.look_up().map_err(|missing| Error::Away {
        reason: missing.to_string(),
        closed: missing.is_closed(),
    })?;
    match host.address {
        Address::Socket { path } => {
            let url = Login::new("ws://localhost/", &host.token).url;
            open(WebSocket::dial_socket(&path, &url).await?).await
        }
        Address::Tcp { host: name, port } => {
            let url = Login::new(&format!("ws://{name}:{port}/"), &host.token).url;
            open(WebSocket::dial(&url).await?).await
        }
    }
}

impl Error {
    /// This failure to reach VS Code's host, which a later look may get past: the host, its token
    /// and its version are another's once VS Code restarts.
    pub(crate) fn away(self) -> Self {
        let reason = match self {
            Self::Away { .. } => return self,
            Self::Unreachable(reason) => {
                format!("VS Code's agent host does not answer: {reason:#}")
            }
            Self::Refused(reason) => {
                format!("VS Code's agent host refused the token it published: {reason}")
            }
            Self::UnknownVersion { .. } | Self::Unexpected(_) => {
                format!("VS Code's agent host cannot be used: {self}")
            }
        };
        Self::Away {
            reason,
            closed: false,
        }
    }
}

pub(crate) async fn open<T: Transport>(transport: T) -> Result<Client, Error> {
    Client::connect(transport, ClientConfig::default())
        .await
        .map_err(|error| Error::Unreachable(error.into()))
}

#[cfg(any(test, feature = "testing"))]
pub(crate) async fn handshake<T: Transport>(transport: T) -> Result<InitializeResult, Error> {
    initialize(&open(transport).await?, CLIENT_ID).await
}

/// `client_id` names this client to the host, which resumes it by that name on `reconnect`.
pub(crate) async fn initialize(
    client: &Client,
    client_id: &str,
) -> Result<InitializeResult, Error> {
    let initialized = client
        .initialize(
            client_id.to_string(),
            OFFERED.map(String::from).to_vec(),
            vec![ROOT_RESOURCE_URI.to_string()],
        )
        .await
        .map_err(rpc_error)?;
    if !speaks(&initialized.protocol_version) {
        return Err(Error::UnknownVersion {
            found: initialized.protocol_version,
        });
    }
    Ok(initialized)
}

/// Sends `token` as the sign-in to `resource`. A refusal is the host's message; a connection that
/// failed answers `None`, which a later attempt may get past.
pub(crate) async fn authenticate(
    client: &Client,
    resource: &str,
    token: &str,
) -> Result<(), Option<String>> {
    let params = AuthenticateParams {
        channel: ROOT_RESOURCE_URI.to_string(),
        meta: None,
        resource: resource.to_string(),
        token: token.to_string(),
        expires_in: None,
        scopes: None,
        target: None,
        account_id: None,
    };
    match client
        .request::<_, serde_json::Value>("authenticate", params)
        .await
    {
        Ok(_) => Ok(()),
        Err(ClientError::Rpc(error)) => Err(Some(error.message.replace(token, "<redacted>"))),
        Err(_) => Err(None),
    }
}

fn speaks(version: &str) -> bool {
    let mut parts = version.split('.');
    matches!(
        (parts.next(), parts.next()),
        (Some("1"), Some(_)) | (Some("0"), Some("9"))
    )
}

/// Whether `error` says the connection closed before the host answered.
pub(crate) fn cut_off(error: &ClientError) -> bool {
    match error {
        // The SDK, not the host, answers -32000 for a request pending when its connection closes.
        ClientError::Rpc(error) => error.code == -32000,
        ClientError::Shutdown | ClientError::Transport(_) => true,
        _ => false,
    }
}

/// Whether `code` refuses the credentials, which no retry gets past.
pub(crate) fn refuses(code: i32) -> bool {
    [AUTH_REQUIRED, PERMISSION_DENIED].contains(&code)
}

fn rpc_error(error: ClientError) -> Error {
    match error {
        ClientError::Rpc(error) if refuses(error.code) => Error::Refused(error.message),
        ClientError::Rpc(error) => Error::Unexpected(error.message),
        ClientError::Transport(error) => Error::Unreachable(error.into()),
        other => Error::Unexpected(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_rides_in_the_url_as_tkn() {
        assert_eq!(
            Login::new("wss://host/", "a b").url,
            "wss://host/?tkn=a%20b"
        );
        assert_eq!(
            Login::new("wss://host/?x=1", "t").url,
            "wss://host/?x=1&tkn=t"
        );
        assert_eq!(Login::new("ws://host:8080", "").url, "ws://host:8080");
    }

    #[test]
    fn a_resource_token_is_kept_off_the_url_and_out_of_debug() {
        let login = Login::new("ws://host/", "a").with_resource_token("ghp_secret");
        assert_eq!(login.url, "ws://host/?tkn=a");
        assert!(!format!("{login:?}").contains("ghp_secret"));
        let login = Login::new("ws://host/?x=1", "c0nn3ct").with_resource_token("ghp_secret");
        let debug = format!("{login:?}");
        assert!(!debug.contains("c0nn3ct"), "{debug}");
        assert!(debug.contains("ws://host/?x=1&tkn=<redacted>"), "{debug}");
        assert_eq!(
            Login::new("ws://host/", "")
                .with_resource_token("")
                .resource_token,
            None
        );
    }
}
