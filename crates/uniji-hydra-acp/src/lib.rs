//! A Uniji protocol server in front of a hydra-acp daemon.
//!
//! hydra-acp runs ACP agents behind a WebSocket and a REST API of its own. This
//! crate attaches to it, folds what its sessions send into Uniji transcripts, and
//! answers through `uniji-server`'s `Backend`, so a Uniji client reaches hydra's
//! sessions. [`open_pipe`] runs the translator in the caller's process, serving one
//! client over a pair of channels; [`Hub`] is the translator itself, for a server
//! that serves it over a socket with `uniji-server`'s `serve_on`.
//!
//! It is an example of a translator built on `uniji-server`, not a promised API: the
//! wire is the contract, and this crate's Rust API, like `uniji-server`'s, may
//! change in any release.
//!
//! ```
//! let runtime = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?;
//! let nothing_listening = "ws://127.0.0.1:9/acp";
//! let refused = runtime.block_on(uniji_hydra_acp::open_pipe(nothing_listening, "token"));
//! assert!(refused.is_err());
//! # Ok::<(), std::io::Error>(())
//! ```

mod agents;
mod archive;
mod backend;
pub mod extension;
mod fork;
mod hub;
mod list;
mod pipe;
mod rest;
mod signal;
#[cfg(test)]
mod snapshot;
#[cfg(feature = "testing")]
pub mod testing;
mod transcript;
mod upstream;
pub mod version;

pub use hub::{ArchiveChanged, Archived, Hub};
pub use pipe::{Pipe, open_pipe, open_pipe_archived};
pub use uniji_server::pipe::{Delivery, OpenError, PipeClosed};
pub use upstream::{Liveness, Refused, Unreachable};

/// hydra's own port, which a plain `ws` address defaults to.
const PORT: u16 = 55514;

/// The socket a declared hydra address names, as the app's backend form reads one: `desk` is
/// `wss://desk/acp`, only a plain `ws` address defaults to port 55514, and a schemed address
/// drops its `hydra+` prefix, its user and its query. hydra serves its socket at `/acp` alone.
#[must_use]
pub fn acp_url(address: &str) -> String {
    let address = address.trim();
    let (scheme, rest) = address.split_once("://").unwrap_or(("wss", address));
    let scheme = scheme.to_ascii_lowercase();
    let secure = match scheme.strip_prefix("hydra+").unwrap_or(&scheme) {
        "wss" | "https" => true,
        "ws" | "http" => false,
        _ => return address.to_string(),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = authority.rsplit('@').next().unwrap_or_default();
    let has_port = host
        .rsplit_once(':')
        .is_some_and(|(_, port)| port.parse::<u16>().is_ok());
    match (secure, has_port) {
        (true, _) => format!("wss://{}/acp", host.strip_suffix(":443").unwrap_or(host)),
        (false, true) => format!("ws://{host}/acp"),
        (false, false) => format!("ws://{host}:{PORT}/acp"),
    }
}

#[cfg(test)]
mod tests {
    use super::acp_url;

    #[test]
    fn a_hydra_address_reads_as_the_apps_candidate() {
        for (typed, url) in [
            ("desk", "wss://desk/acp"),
            (" desk:443 ", "wss://desk/acp"),
            ("desk:55514", "wss://desk:55514/acp"),
            ("ws://desk", "ws://desk:55514/acp"),
            ("WSS://desk", "wss://desk/acp"),
            ("http://127.0.0.1:9", "ws://127.0.0.1:9/acp"),
            ("hydra+wss://u@desk/acp?token=t", "wss://desk/acp"),
            ("ws://[::1]", "ws://[::1]:55514/acp"),
        ] {
            assert_eq!(acp_url(typed), url, "{typed}");
        }
    }
}
