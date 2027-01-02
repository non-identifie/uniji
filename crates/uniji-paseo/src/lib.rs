//! A Uniji protocol server in front of a Paseo daemon.
//!
//! Paseo runs coding agents behind a WebSocket of its own, direct or through its
//! relay. This crate attaches to it, folds what its agents send into Uniji
//! transcripts, and answers through `uniji-server`'s `Backend`, so a Uniji client
//! reaches Paseo's agents. [`open_pipe`] runs the translator in the caller's
//! process, serving one client over a pair of channels; [`run`] serves it over a
//! socket.
//!
//! It is an example of a translator built on `uniji-server`, not a promised API: the
//! wire is the contract, and this crate's Rust API, like `uniji-server`'s, may
//! change in any release.
//!
//! ```
//! let runtime = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?;
//! let nothing_listening = uniji_paseo::Endpoint::Direct {
//!     url: "ws://127.0.0.1:9/ws".into(),
//!     password: None,
//!     client_id: "example".into(),
//! };
//! let refused = runtime.block_on(uniji_paseo::open_pipe(nothing_listening));
//! assert!(refused.is_err());
//! # Ok::<(), std::io::Error>(())
//! ```

mod accounts;
mod backend;
mod file_links;
#[cfg(test)]
mod fixtures;
mod fold;
mod held;
mod hub;
mod kept;
mod map;
mod media;
mod pipe;
mod recall;
pub mod relay;
mod serve;
mod session_diff;
#[cfg(test)]
mod snapshot;
#[cfg(feature = "testing")]
pub mod testing;
mod upstream;
pub mod version;
mod wire;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Result;
use tokio::net::TcpListener;
use uniji_server::listener_token::ListenerToken;

pub use uniji_server::pipe::{Delivery, OpenError, Pipe, PipeClosed};

/// Where an in-process translator finds its Paseo daemon.
/// `client_id` is kept across launches, as Paseo's app keeps its own: Paseo
/// resumes one session per client id, so two clients must not share one.
#[non_exhaustive]
pub enum Endpoint {
    /// Straight to the daemon's WebSocket.
    Direct {
        /// The `ws://` or `wss://` address of the daemon's `/ws` socket.
        url: String,
        /// The daemon's password, when it asks for one.
        password: Option<String>,
        /// The identity Paseo resumes one session under.
        client_id: String,
    },
    /// Through Paseo's relay, paired as Paseo's own app pairs.
    Relay {
        /// The pairing link `paseo daemon pair` prints.
        offer: relay::Offer,
        /// The daemon's password, when it asks for one.
        password: Option<String>,
        /// The identity Paseo resumes one session under.
        client_id: String,
    },
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct {
                url,
                password,
                client_id,
            } => f
                .debug_struct("Direct")
                .field("url", url)
                .field("password", &redacted(password.as_ref()))
                .field("client_id", client_id)
                .finish(),
            Self::Relay {
                offer,
                password,
                client_id,
            } => f
                .debug_struct("Relay")
                .field("offer", offer)
                .field("password", &redacted(password.as_ref()))
                .field("client_id", client_id)
                .finish(),
        }
    }
}

fn redacted(password: Option<&String>) -> &'static str {
    if password.is_some() {
        "<set>"
    } else {
        "<none>"
    }
}

impl Endpoint {
    fn client_id(&self) -> &str {
        match self {
            Self::Direct { client_id, .. } | Self::Relay { client_id, .. } => client_id,
        }
    }

    /// A backend `config.toml` declares: through the relay when a pairing link is
    /// kept for it, else directly at its address, read as [`paseo_url`] reads it.
    ///
    /// # Errors
    ///
    /// When the pairing link is not one Paseo prints.
    pub fn declared(
        address: &str,
        password: Option<String>,
        pairing_link: Option<String>,
        client_id: String,
    ) -> Result<Self, relay::OfferError> {
        Ok(match pairing_link {
            Some(link) => Self::Relay {
                offer: relay::Offer::parse(&link)?,
                password,
                client_id,
            },
            None => Self::Direct {
                url: paseo_url(address),
                password,
                client_id,
            },
        })
    }
}

/// The socket a declared Paseo address names, as the app's backend form reads one:
/// `host:port` is `ws://host:port/ws`, a bare host or one on 443 is `wss://host/ws`,
/// and a schemed address keeps its scheme, `paseo+` dropped, and any path but `/`.
/// Paseo upgrades a socket at `/ws` alone (`websocket-server.ts`).
pub fn paseo_url(address: &str) -> String {
    let address = address.trim();
    let address = address.strip_prefix("paseo+").unwrap_or(address);
    let Some((scheme, rest)) = address.split_once("://") else {
        let (host, port) = address.rsplit_once(':').unwrap_or((address, ""));
        return match port {
            "" | "443" => format!("wss://{host}/ws"),
            port => format!("ws://{host}:{port}/ws"),
        };
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let path = if path.is_empty() || path == "/" {
        "/ws"
    } else {
        path
    };
    format!("{scheme}://{authority}{path}")
}

/// A client's handshake deadline; the agents are read after the open.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);

/// A translator in this process, serving one client over the returned pipe.
/// It runs on the caller's tokio runtime until the pipe is dropped; only each
/// row's repository and headline outlive it, for the next pipe to start from.
///
/// # Errors
///
/// When the daemon cannot be reached, refuses the handshake, or is older than
/// [`version::MINIMUM_VERSION`].
pub async fn open_pipe(endpoint: Endpoint) -> Result<Pipe, OpenError> {
    open_pipe_timed(endpoint, relay::Timing::default()).await
}

/// [`open_pipe`], with the relay link's deadlines set by `timing`.
///
/// # Errors
///
/// As [`open_pipe`].
pub async fn open_pipe_timed(endpoint: Endpoint, timing: relay::Timing) -> Result<Pipe, OpenError> {
    open_pipe_kept(endpoint, timing, None).await
}

/// [`open_pipe`], keeping a person's attachments under `root`, one directory
/// per client id, so they outlive this process.
///
/// # Errors
///
/// As [`open_pipe`].
pub async fn open_pipe_keeping(endpoint: Endpoint, root: PathBuf) -> Result<Pipe, OpenError> {
    let dir = root.join(directory_for(endpoint.client_id()));
    open_pipe_kept(endpoint, relay::Timing::default(), Some(dir)).await
}

/// A client id held by one process at a time, until it is dropped.
#[derive(Debug)]
pub struct HeldClientId {
    id: String,
    _lock: std::fs::File,
}

impl HeldClientId {
    /// `base`, else `base-2`, `base-3` and so on: the first no other process holds under
    /// `root`. Paseo shares one session between two connections under one client id, and the
    /// attachments kept under an id have one writer, so translators running side by side for
    /// one backend each take their own.
    ///
    /// # Errors
    ///
    /// When `root` or a lock file in it cannot be created or locked.
    pub fn first_free(root: &std::path::Path, base: &str) -> std::io::Result<Self> {
        std::fs::create_dir_all(root)?;
        let mut taken = 1_u32;
        loop {
            let id = match taken {
                1 => base.to_owned(),
                n => format!("{base}-{n}"),
            };
            let lock = std::fs::File::create(root.join(format!("{}.lock", directory_for(&id))))?;
            match lock.try_lock() {
                Ok(()) => return Ok(Self { id, _lock: lock }),
                Err(std::fs::TryLockError::WouldBlock) => taken += 1,
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }
    }

    /// The id held.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }
}

async fn open_pipe_kept(
    endpoint: Endpoint,
    timing: relay::Timing,
    dir: Option<PathBuf>,
) -> Result<Pipe, OpenError> {
    let kept = dir.map_or_else(kept::Kept::default, kept::Kept::open);
    let recall = recall_for(endpoint.client_id());
    let opening = async {
        let (upstream, pushes, features) = match endpoint {
            Endpoint::Direct {
                url,
                password,
                client_id,
            } => {
                let hello = upstream::Hello {
                    client_id,
                    client_type: "mobile",
                    password,
                };
                upstream::Upstream::connect(&url, &hello, Some(timing)).await?
            }
            Endpoint::Relay {
                offer,
                password,
                client_id,
            } => {
                let (sink, stream) = relay::dial(&offer, timing).await?;
                let hello = upstream::Hello {
                    client_id,
                    client_type: "mobile",
                    password,
                };
                upstream::Upstream::connect_over(sink, stream, &hello, None, Some(relay::admit))
                    .await?
            }
        };
        let hub =
            hub::Hub::open_hosted(upstream, features, hub::Host::default(), kept, recall).await;
        Ok::<_, OpenError>(pipe::serve_hub(hub, pushes))
    };
    tokio::time::timeout(OPEN_TIMEOUT, opening)
        .await
        .unwrap_or_else(|_| {
            Err(OpenError::Failed(format!(
                "Paseo did not answer within {}s",
                OPEN_TIMEOUT.as_secs()
            )))
        })
}

/// Held for the process, so a pipe reopened on a wake starts from the last one's readings.
static RECALLS: LazyLock<Mutex<HashMap<String, Arc<recall::Recall>>>> =
    LazyLock::new(Mutex::default);

fn recall_for(client_id: &str) -> Arc<recall::Recall> {
    let mut recalls = RECALLS.lock().unwrap_or_else(PoisonError::into_inner);
    Arc::clone(recalls.entry(client_id.to_owned()).or_default())
}

/// Paseo's ids are kept per client id, which is per backend.
fn directory_for(client_id: &str) -> String {
    client_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// What [`run`] serves: where to listen and which Paseo daemon to translate.
pub struct Config {
    /// The address clients connect to.
    pub listen: SocketAddr,
    /// The Paseo daemon's address, read as [`paseo_url`] reads it.
    pub paseo: String,
    /// The daemon's password, when it asks for one.
    pub password: Option<String>,
    /// Where a person's attachments are kept across restarts.
    pub kept: PathBuf,
    /// The token a client presents to connect.
    pub token: ListenerToken,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("listen", &self.listen)
            .field("paseo", &self.paseo)
            .field("password", &redacted(self.password.as_ref()))
            .field("kept", &self.kept)
            .field("token", &self.token)
            .finish()
    }
}

/// Binds `config.listen` and serves until the daemon link or the listener ends.
///
/// # Errors
///
/// When the address cannot be bound or the Paseo daemon cannot be reached.
pub async fn run(config: Config) -> Result<()> {
    run_on(uniji_server::serve::bind(config.listen).await?, config).await
}

/// Serves on `listener`, already bound, rather than on `config.listen`.
///
/// # Errors
///
/// As [`run`], minus the bind.
pub async fn run_on(listener: TcpListener, config: Config) -> Result<()> {
    let hello = upstream::Hello {
        client_id: "uniji-paseo-translator".into(),
        client_type: "cli",
        password: config.password,
    };
    let (upstream, pushes, features) =
        upstream::Upstream::connect(&paseo_url(&config.paseo), &hello, None).await?;
    let kept = kept::Kept::open(config.kept);
    let hub = hub::Hub::start_hosted(upstream, features, hub::Host::local(), kept).await?;
    let pump = tokio::spawn(Arc::clone(&hub).pump(pushes));
    tokio::spawn(Arc::clone(&hub).read_accounts());
    tokio::select! {
        served = uniji_server::serve::serve_on(listener, hub, Some(config.token)) => served,
        pumped = pump => pumped?,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_endpoints_debug_output_never_carries_the_password() {
        let endpoint = Endpoint::Direct {
            url: "ws://host:6767/ws".into(),
            password: Some("hunter2".into()),
            client_id: "c".into(),
        };
        let shown = format!("{endpoint:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(shown.contains("<set>"), "{shown}");
    }

    #[test]
    fn a_client_id_is_held_by_one_at_a_time_and_free_again_once_dropped() {
        let root = tempfile::tempdir().unwrap();
        let first = HeldClientId::first_free(root.path(), "desk").unwrap();
        let second = HeldClientId::first_free(root.path(), "desk").unwrap();
        assert_eq!((first.id(), second.id()), ("desk", "desk-2"));
        drop(first);
        let again = HeldClientId::first_free(root.path(), "desk").unwrap();
        assert_eq!(again.id(), "desk");
    }

    #[test]
    fn a_paseo_address_reads_as_the_apps_candidate() {
        for (typed, url) in [
            ("host.tail.ts.net:6767", "ws://host.tail.ts.net:6767/ws"),
            ("host", "wss://host/ws"),
            ("host:443", "wss://host/ws"),
            (" host:6767 ", "ws://host:6767/ws"),
            ("paseo+ws://host:6767/ws", "ws://host:6767/ws"),
            ("paseo+wss://host", "wss://host/ws"),
            ("ws://127.0.0.1:6767", "ws://127.0.0.1:6767/ws"),
            ("ws://127.0.0.1:6767/", "ws://127.0.0.1:6767/ws"),
            ("ws://127.0.0.1:6767/other", "ws://127.0.0.1:6767/other"),
        ] {
            assert_eq!(paseo_url(typed), url, "{typed}");
        }
    }
}
