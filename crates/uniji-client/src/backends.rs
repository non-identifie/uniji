//! The backends the configuration file declares, and how each kind is reached.
//!
//! This crate knows no translator. A [`Connectors`] holds one connector per
//! backend kind, a function from a declared backend to a [`Link`], and the
//! binary hands in the ones it was built with. A backend whose kind none of
//! them serves fails when it is dialled, naming the kind.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};

use uniji_config::{BackendKind, Credential, CredentialStore, StoreError, UserBackend};
use uniji_protocol::initialize::Implementation;

use crate::link::Link;
use crate::merge::{BackendId, Dial, Redial};
use crate::{Refused, WebSocketLink, handshake};

/// How long a connector has to hand over its link.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// A backend the file declares, with the secret it connects with.
#[derive(Debug, Clone)]
pub struct Declared {
    /// Its id in the configuration file.
    pub id: BackendId,
    /// Its table in the configuration file.
    pub backend: UserBackend,
    /// Its secret.
    pub credential: Credential,
}

/// Why a declared backend is not connected to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Why {
    /// Its table says `off = true`.
    Off,
    /// The daemon on this machine relays it, so its sessions come over that link.
    Relayed,
    /// No secret is kept for it, and its kind needs one.
    NoCredential,
}

/// A declared backend a client leaves out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftOut {
    /// Its id in the configuration file.
    pub id: BackendId,
    /// An off backend reads [`Why::Off`] whether or not it has a credential.
    pub why: Why,
}

/// What the file declares, sorted into what a client connects to and what it
/// leaves out, each by id: the order the configuration holds them in.
#[derive(Debug, Clone, Default)]
pub struct Declarations {
    /// The backends to connect to.
    pub reached: Vec<Declared>,
    /// The backends that are off or have no credential.
    pub left_out: Vec<LeftOut>,
}

impl Declarations {
    /// Sorts the backends `declared` holds by whether `credentials` keeps a
    /// secret for each.
    ///
    /// # Errors
    ///
    /// When the credentials file exists and cannot be read.
    pub fn read(
        declared: &BTreeMap<String, UserBackend>,
        credentials: &CredentialStore,
    ) -> Result<Self, StoreError> {
        let mut kept = credentials.all()?;
        let mut sorted = Self::default();
        for (id, backend) in declared {
            let left_out = |why| LeftOut {
                id: BackendId(id.clone()),
                why,
            };
            if backend.off {
                sorted.left_out.push(left_out(Why::Off));
            } else if backend.relays() {
                sorted.left_out.push(left_out(Why::Relayed));
            } else if let Some(credential) = kept
                .remove(id)
                .or_else(|| (!backend.kind.needs_credential()).then(Credential::default))
            {
                sorted.reached.push(Declared {
                    id: BackendId(id.clone()),
                    backend: backend.clone(),
                    credential,
                });
            } else {
                sorted.left_out.push(left_out(Why::NoCredential));
            }
        }
        Ok(sorted)
    }
}

/// A link to a backend once it is made.
pub type Linking = Pin<Box<dyn Future<Output = Result<Box<dyn Link>>> + Send>>;

type Connector = Box<dyn Fn(Declared) -> Linking + Send + Sync>;

/// One connector per backend kind.
#[derive(Default)]
pub struct Connectors {
    by_kind: BTreeMap<BackendKind, Connector>,
}

impl fmt::Debug for Connectors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.by_kind.keys()).finish()
    }
}

impl Connectors {
    /// No connector: every kind fails when dialled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reaches backends of `kind` with `connector`, replacing the one it had.
    #[must_use]
    pub fn with<Made>(
        mut self,
        kind: BackendKind,
        connector: impl Fn(Declared) -> Made + Send + Sync + 'static,
    ) -> Self
    where
        Made: Future<Output = Result<Box<dyn Link>>> + Send + 'static,
    {
        self.by_kind.insert(
            kind,
            Box::new(move |declared| Box::pin(connector(declared))),
        );
        self
    }

    /// Whether a connector reaches backends of `kind`.
    pub fn serves(&self, kind: &BackendKind) -> bool {
        self.by_kind.contains_key(kind)
    }

    /// Opens a link to `declared` with its kind's connector.
    ///
    /// # Errors
    ///
    /// The future fails when no connector serves the backend's kind, naming the
    /// kind as one this build leaves out, and as the connector does.
    pub fn link(&self, declared: Declared) -> Linking {
        let kind = declared.backend.kind.clone();
        match self.by_kind.get(&kind) {
            Some(connector) => connector(declared),
            None => Box::pin(async move {
                Err(Refused(format!("this build leaves out {kind} servers")).into())
            }),
        }
    }

    /// Opens a link to `declared` and completes the handshake on it,
    /// announcing `client`.
    ///
    /// # Errors
    ///
    /// The future fails as [`Self::link`] and [`handshake`] do, and when the
    /// connector hands over no link within ten seconds.
    pub fn dial(&self, declared: Declared, client: Implementation) -> Dial {
        let named = if declared.backend.kind.needs_address() {
            declared.backend.address.clone()
        } else {
            declared.id.0.clone()
        };
        let linking = self.link(declared);
        Box::pin(async move {
            let link = tokio::time::timeout(DIAL_TIMEOUT, linking)
                .await
                .map_err(|_| {
                    anyhow!("{named} did not answer within {}s", DIAL_TIMEOUT.as_secs())
                })??;
            handshake(link, &client).await
        })
    }

    /// [`Self::dial`] each time the merge asks, for a backend it redials while
    /// its link is lost.
    pub fn redial(self: &Arc<Self>, declared: Declared, client: Implementation) -> Redial {
        let connectors = Arc::clone(self);
        Box::new(move || connectors.dial(declared.clone(), client.clone()))
    }
}

/// The connector for [`BackendKind::UNIJI`]: a WebSocket to the backend's
/// address, presenting the device token `uniji server add` kept.
///
/// # Errors
///
/// As [`WebSocketLink::connect`] does.
pub async fn uniji(declared: Declared) -> Result<Box<dyn Link>> {
    let token = declared.credential.token.as_deref();
    let link = WebSocketLink::connect(&declared.backend.address, token).await?;
    Ok(Box::new(link))
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use uniji_config::UserConfig;
    use uniji_daemon::testing::WebSocketDaemon;

    use super::*;
    use crate::merge::{LinkState, Merge, Reach};

    const DEVICE_TOKEN: &str = "device-token-for-the-test";

    fn declared(source: &str) -> BTreeMap<String, UserBackend> {
        UserConfig::parse(source, Path::new("config.toml"))
            .expect("the file parses")
            .backends
    }

    fn credentials(held: &[(&str, &str)]) -> (tempfile::TempDir, CredentialStore) {
        let dir = tempfile::tempdir().expect("a temp dir");
        let store = CredentialStore::at(dir.path().join("credentials.json"));
        for (id, token) in held {
            let credential = Credential {
                token: Some((*token).to_string()),
                ..Credential::default()
            };
            store.set(id, credential).expect("the credential is kept");
        }
        (dir, store)
    }

    fn client() -> Implementation {
        Implementation::new("backends-test", "0")
    }

    #[test]
    fn an_off_backend_a_relayed_one_and_one_missing_its_credential_are_left_out() {
        let backends = declared(
            "[servers.desk]\nkind = \"uniji\"\naddress = \"ws://desk\"\n\
             [servers.attic]\nkind = \"uniji\"\naddress = \"ws://attic\"\noff = true\n\
             [servers.cellar]\nkind = \"other\"\naddress = \"cellar\"\n\
             [servers.relayed]\nkind = \"other\"\naddress = \"r\"\nrelay = true\n\
             [servers.server]\nkind = \"ssh\"\naddress = \"server\"\n",
        );
        let (_dir, store) = credentials(&[("desk", "t"), ("attic", "t"), ("relayed", "t")]);

        let sorted = Declarations::read(&backends, &store).expect("reads");

        let reached: Vec<&str> = sorted.reached.iter().map(|b| b.id.0.as_str()).collect();
        assert_eq!(
            reached,
            ["desk", "server"],
            "an ssh backend keeps no credential"
        );
        assert_eq!(
            sorted.left_out,
            [
                LeftOut {
                    id: "attic".into(),
                    why: Why::Off
                },
                LeftOut {
                    id: "cellar".into(),
                    why: Why::NoCredential
                },
                LeftOut {
                    id: "relayed".into(),
                    why: Why::Relayed
                },
            ]
        );
    }

    #[tokio::test]
    async fn the_uniji_connector_presents_the_device_token() {
        let daemon = WebSocketDaemon::admitting(DEVICE_TOKEN)
            .await
            .expect("the daemon serves");
        let source = format!(
            "[servers.desk]\nkind = \"uniji\"\naddress = \"{}\"\n",
            daemon.address()
        );
        let connectors = Connectors::new().with(BackendKind::UNIJI, uniji);
        let dial = |token: &str| {
            let (_dir, store) = credentials(&[("desk", token)]);
            let mut sorted = Declarations::read(&declared(&source), &store).expect("reads");
            connectors.dial(sorted.reached.remove(0), client())
        };

        let connection = dial(DEVICE_TOKEN)
            .await
            .unwrap_or_else(|error| panic!("the token is admitted; got {error:#}"));
        assert_eq!(connection.initialized.info.name, "uniji-daemon");

        let refused = dial("a-token-it-never-paired")
            .await
            .expect_err("the token is refused");
        assert!(
            format!("{refused:#}").contains("uniji server add"),
            "{refused:#}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_dial_refused_for_cleartext_is_not_repeated() {
        let dials = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&dials);
        let connectors = Arc::new(Connectors::new().with(
            BackendKind::UNIJI,
            move |declared: Declared| {
                counted.fetch_add(1, Ordering::Relaxed);
                uniji(declared)
            },
        ));
        let backends = declared("[servers.work]\nkind = \"uniji\"\naddress = \"ws://work:9\"\n");
        let (_dir, store) = credentials(&[("work", DEVICE_TOKEN)]);
        let mut sorted = Declarations::read(&backends, &store).expect("reads");
        let merge = Merge::reaching(vec![(
            "work".into(),
            Reach::Redialled {
                connected: None,
                redial: connectors.redial(sorted.reached.remove(0), client()),
            },
        )]);

        tokio::time::sleep(Duration::from_secs(60)).await;

        let Some(LinkState::Down {
            reason: Some(reason),
        }) = merge.link(&"work".into())
        else {
            panic!("down with a reason; got {:?}", merge.link(&"work".into()));
        };
        assert!(reason.contains("to work in cleartext"), "{reason}");
        assert_eq!(dials.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_kind_no_connector_serves_fails_naming_it() {
        let backends = declared("[servers.desk]\nkind = \"other\"\naddress = \"desk\"\n");
        let (_dir, store) = credentials(&[("desk", "t")]);
        let mut sorted = Declarations::read(&backends, &store).expect("reads");
        let connectors = Connectors::new().with(BackendKind::UNIJI, uniji);
        assert!(connectors.serves(&BackendKind::UNIJI));
        assert!(!connectors.serves(&BackendKind::named("other")));

        let failed = connectors
            .dial(sorted.reached.remove(0), client())
            .await
            .expect_err("no connector serves the kind");
        assert_eq!(failed.to_string(), "this build leaves out other servers");
    }
}
