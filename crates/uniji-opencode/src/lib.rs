//! A Uniji protocol server in front of an `opencode serve` HTTP API.
//!
//! `OpenCode` serves its sessions over HTTP, with a server-sent event stream for
//! what happens in them. This crate reads that API with a pairing token, folds what it
//! sends into Uniji transcripts, and answers through `uniji-server`'s `Backend`, so a
//! Uniji client reaches `OpenCode`'s sessions. [`open_pipe`] runs the translator in the
//! caller's process, serving one client over a pair of channels; [`run`] serves it over a
//! socket.
//!
//! It is not built by the `OpenCode` team and is not affiliated with them in any way.
//!
//! It is an example of a translator built on `uniji-server`, not a promised API: the
//! wire is the contract, and this crate's Rust API, like `uniji-server`'s, may
//! change in any release.
//!
//! ```
//! let runtime = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?;
//! let nothing_listening = uniji_opencode::Login {
//!     url: "http://127.0.0.1:9".into(),
//!     token: "unused".into(),
//! };
//! let refused = runtime.block_on(uniji_opencode::open_pipe(nothing_listening, None));
//! assert!(refused.is_err());
//! # Ok::<(), std::io::Error>(())
//! ```

mod ask;
mod backend;
mod client;
mod commands;
mod directory;
mod file_links;
mod hub;
mod inbox;
mod list;
mod media;
mod options;
mod pipe;
mod shell;
#[cfg(test)]
mod snapshot;
mod turns;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::net::SocketAddr;

use uniji_server::listener_token::ListenerToken;

pub use client::{
    Client, Error, EventStream, Info, KNOWN_MAJOR, KNOWN_VERSION, Login, MINIMUM_VERSION, Read,
    SESSION_ID_META, in_known_major,
};
pub use hub::Hub;
pub use pipe::open_pipe;

/// The origin a declared `OpenCode` address names, as the app's backend form reads one: a bare
/// host or one on 443 is `https://host`, a host with another port is `http://host:port`, and a
/// schemed address drops its `opencode+` prefix, its user and its path.
#[must_use]
pub fn server_url(address: &str) -> String {
    let address = address.trim();
    let (scheme, rest) = match address.split_once("://") {
        Some((scheme, rest)) => (Some(scheme.to_ascii_lowercase()), rest),
        None => (None, address),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = authority.rsplit('@').next().unwrap_or_default();
    let port = host
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse::<u16>().ok());
    let scheme = scheme
        .as_deref()
        .map(|scheme| scheme.strip_prefix("opencode+").unwrap_or(scheme));
    let secure = match scheme {
        Some("https") => true,
        Some("http") => false,
        Some(_) => return address.to_string(),
        None => matches!(port, None | Some(443)),
    };
    if secure {
        format!("https://{}", host.strip_suffix(":443").unwrap_or(host))
    } else {
        format!("http://{host}")
    }
}

/// Where to listen, which server to read and what clients present.
#[derive(Debug)]
pub struct Config {
    /// The address the Uniji protocol is served on.
    pub listen: SocketAddr,
    /// The `opencode serve` the protocol is served from.
    pub login: Login,
    /// What a client presents to connect.
    pub token: ListenerToken,
}

/// Serves the Uniji protocol on `config.listen` until the listener fails.
///
/// # Errors
/// Fails when the server cannot be reached or refuses the login, or when the listener fails.
pub async fn run(config: Config) -> anyhow::Result<()> {
    let hub = Hub::connect(config.login).await?;
    uniji_server::serve::serve(config.listen, hub, Some(config.token)).await
}

#[cfg(test)]
mod tests {
    use super::server_url;

    #[test]
    fn an_opencode_address_reads_as_the_apps_candidate() {
        for (typed, url) in [
            ("desk", "https://desk"),
            ("desk:443", "https://desk"),
            ("HTTPS://desk", "https://desk"),
            (" desk:4096 ", "http://desk:4096"),
            ("http://127.0.0.1:4096/", "http://127.0.0.1:4096"),
            ("opencode+https://u@desk:443/x?y", "https://desk"),
            ("https://desk:8443", "https://desk:8443"),
        ] {
            assert_eq!(server_url(typed), url, "{typed}");
        }
    }
}
