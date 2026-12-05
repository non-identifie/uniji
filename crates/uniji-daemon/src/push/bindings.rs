//! Each phone's binding, kept in `data_dir/push.json`.

use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::sync::Mutex;
use uniji_protocol::push::{PushEvent, PushKey, PushRegisterRequest};
use uniji_protocol::{RpcError, TooLarge, TooLargeOf};
use uniji_server::devices::{DeviceId, DeviceStore};

/// `apns-collapse-id`'s limit, which the push service enforces too.
const COLLAPSE_ID_HEX_CHARS: usize = 64;
pub(super) const MAX_BINDINGS: u64 = 32;
pub(super) const MAX_PUSH_URL_BYTES: u64 = 2048;
pub(super) const MAX_SEND_TOKEN_BYTES: u64 = 512;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refused {
    #[error("over the {} bytes this daemon takes", .0.limit)]
    TooLong(TooLarge),
    #[error("this daemon already holds {MAX_BINDINGS} push bindings")]
    TooMany,
    #[error("the registering device is not paired")]
    NotPaired,
    #[error("reading the paired devices: {0:#}")]
    Devices(anyhow::Error),
    #[error("writing the push bindings: {0}")]
    Write(#[from] std::io::Error),
}

impl From<Refused> for RpcError {
    fn from(refused: Refused) -> Self {
        let message = refused.to_string();
        match refused {
            Refused::TooLong(over) => Self::too_large(&over, message),
            Refused::TooMany => Self::too_many_bindings(MAX_BINDINGS),
            Refused::NotPaired => Self::access_revoked(message),
            Refused::Devices(_) | Refused::Write(_) => Self::internal_error(message),
        }
    }
}

fn within(what: TooLargeOf, text: &str, limit: u64) -> Result<(), Refused> {
    let size = count(text.len());
    if size > limit {
        return Err(Refused::TooLong(TooLarge {
            what,
            limit,
            size: Some(size),
            name: None,
        }));
    }
    Ok(())
}

fn count(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Binding {
    pub(crate) push_url: String,
    pub(crate) send_token: String,
    #[serde(with = "stored_events")]
    pub(crate) events: Vec<PushEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) key: Option<PushKey>,
    /// The paired device that registered it; `None` for a local connection,
    /// which no revocation reaches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) device: Option<DeviceId>,
}

/// A stored event's spelling, which a wire rename leaves: an unknown name is never sent.
mod stored_events {
    use serde::{Deserialize, Deserializer, Serializer};
    use uniji_protocol::push::PushEvent;

    const NEEDS_USER: &str = "needs_you";

    pub(super) fn serialize<S: Serializer>(
        events: &[PushEvent],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(events.iter().map(|event| match event {
            PushEvent::NeedsUser => PushEvent::Other(NEEDS_USER.to_string()),
            event => event.clone(),
        }))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<PushEvent>, D::Error> {
        let stored = Vec::<PushEvent>::deserialize(deserializer)?;
        Ok(stored
            .into_iter()
            .map(|event| match event {
                PushEvent::Other(name) if name == NEEDS_USER => PushEvent::NeedsUser,
                event => event,
            })
            .collect())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stored {
    collapse_secret: String,
    bindings: Vec<Binding>,
    /// Absent from a file written before bindings recorded their device, whose
    /// bindings are dropped on load: none can be tied to a revocation.
    #[serde(default)]
    devices_recorded: bool,
}

impl Stored {
    // With no OS random source there is nothing sound to derive the collapse secret from.
    #[allow(clippy::expect_used)]
    fn fresh() -> Self {
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).expect("the system has a random source");
        Self {
            collapse_secret: HEXLOWER.encode(&secret),
            bindings: Vec::new(),
            devices_recorded: true,
        }
    }
}

pub(crate) struct Bindings {
    path: PathBuf,
    stored: Mutex<Stored>,
}

impl Bindings {
    pub(crate) fn load(path: PathBuf) -> Self {
        let mut stored = read(&path).unwrap_or_else(Stored::fresh);
        if !stored.devices_recorded {
            stored.bindings.clear();
            stored.devices_recorded = true;
        }
        Self {
            path,
            stored: Mutex::new(stored),
        }
    }

    /// Answers the events bound, without the ones this version does not know.
    ///
    /// A `device` must be paired in `devices`, read under the bindings' lock so a
    /// revocation `keep_paired` already applied cannot be undone; with no store, it is refused.
    pub(crate) async fn register(
        &self,
        params: PushRegisterRequest,
        device: Option<DeviceId>,
        devices: Option<&DeviceStore>,
    ) -> Result<Vec<PushEvent>, Refused> {
        within(TooLargeOf::PushUrl, &params.push_url, MAX_PUSH_URL_BYTES)?;
        within(
            TooLargeOf::SendToken,
            &params.send_token,
            MAX_SEND_TOKEN_BYTES,
        )?;
        let mut events = Vec::new();
        for event in params.events {
            if !matches!(event, PushEvent::Other(_)) && !events.contains(&event) {
                events.push(event);
            }
        }
        let mut stored = self.stored.lock().await;
        if let Some(device) = &device {
            let store = devices.ok_or(Refused::NotPaired)?.clone();
            let paired = tokio::task::spawn_blocking(move || store.ids())
                .await
                .map_err(|err| Refused::Devices(err.into()))?
                .map_err(Refused::Devices)?;
            if !paired.contains(device) {
                return Err(Refused::NotPaired);
            }
        }
        stored
            .bindings
            .retain(|binding| binding.send_token != params.send_token);
        if count(stored.bindings.len()) >= MAX_BINDINGS {
            return Err(Refused::TooMany);
        }
        stored.bindings.push(Binding {
            push_url: params.push_url,
            send_token: params.send_token,
            events: events.clone(),
            key: params.key,
            device,
        });
        write(&self.path, &stored).await?;
        Ok(events)
    }

    pub(crate) async fn unregister(&self, send_token: &str) -> std::io::Result<()> {
        let mut stored = self.stored.lock().await;
        stored
            .bindings
            .retain(|binding| binding.send_token != send_token);
        write(&self.path, &stored).await
    }

    /// Drops every binding whose device is no longer paired in `store`.
    ///
    /// The store is read under the bindings' lock: `register` takes the same
    /// lock, so every binding seen here came from a device the read includes
    /// unless it has since been revoked.
    pub(crate) async fn keep_paired(&self, store: &DeviceStore) -> anyhow::Result<()> {
        let mut stored = self.stored.lock().await;
        if stored
            .bindings
            .iter()
            .all(|binding| binding.device.is_none())
        {
            return Ok(());
        }
        let paired = {
            let store = store.clone();
            tokio::task::spawn_blocking(move || store.ids()).await??
        };
        let before = stored.bindings.len();
        stored.bindings.retain(|binding| {
            binding
                .device
                .as_ref()
                .is_none_or(|device| paired.contains(device))
        });
        if stored.bindings.len() != before {
            write(&self.path, &stored).await?;
        }
        Ok(())
    }

    pub(crate) async fn targets(&self, event: &PushEvent) -> Vec<Binding> {
        self.stored
            .lock()
            .await
            .bindings
            .iter()
            .filter(|binding| binding.events.contains(event))
            .cloned()
            .collect()
    }

    /// # Panics
    ///
    /// Never: HMAC takes a key of any length.
    // `new_from_slice` fails for no key length, which `# Panics` says.
    #[allow(clippy::expect_used)]
    pub(crate) async fn collapse_id(&self, session_id: &str) -> String {
        let stored = self.stored.lock().await;
        let mut mac = Hmac::<Sha256>::new_from_slice(stored.collapse_secret.as_bytes())
            .expect("HMAC takes a key of any length");
        mac.update(session_id.as_bytes());
        let mut hex = HEXLOWER.encode(&mac.finalize().into_bytes());
        hex.truncate(COLLAPSE_ID_HEX_CHARS);
        hex
    }
}

fn read(path: &Path) -> Option<Stored> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return None,
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "cannot read the push bindings");
            return None;
        }
    };
    match serde_json::from_slice(&bytes) {
        Ok(stored) => Some(stored),
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "starting with no push bindings: the file does not parse");
            None
        }
    }
}

async fn write(path: &Path, stored: &Stored) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(stored).map_err(std::io::Error::other)?;
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || write_private(&path, &bytes))
        .await
        .map_err(std::io::Error::other)?
}

fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;

    let temporary = path.with_extension("json.tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&temporary, path)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn params(token: &str, events: Vec<PushEvent>) -> PushRegisterRequest {
        PushRegisterRequest {
            push_url: "https://push.example".to_string(),
            send_token: token.to_string(),
            events,
            key: None,
        }
    }

    fn file() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("push.json");
        (dir, path)
    }

    #[tokio::test]
    async fn bindings_survive_a_reload() {
        let (_dir, path) = file();
        let bindings = Bindings::load(path.clone());
        bindings
            .register(params("kept", vec![PushEvent::Lost]), None, None)
            .await
            .expect("written");
        let collapse = bindings.collapse_id("s").await;

        let reloaded = Bindings::load(path);
        let targets = reloaded.targets(&PushEvent::Lost).await;
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].send_token, "kept");
        assert_eq!(reloaded.collapse_id("s").await, collapse);
    }

    #[tokio::test]
    async fn registering_a_token_again_replaces_it_and_unregistering_removes_it() {
        let (_dir, path) = file();
        let bindings = Bindings::load(path);
        bindings
            .register(params("t", vec![PushEvent::Lost]), None, None)
            .await
            .expect("written");
        bindings
            .register(params("t", vec![PushEvent::Failed]), None, None)
            .await
            .expect("written");
        assert!(bindings.targets(&PushEvent::Lost).await.is_empty());
        assert_eq!(bindings.targets(&PushEvent::Failed).await.len(), 1);
        bindings.unregister("t").await.expect("written");
        bindings.unregister("t").await.expect("idempotent");
        assert!(bindings.targets(&PushEvent::Failed).await.is_empty());
    }

    #[tokio::test]
    async fn an_unknown_event_is_left_out_of_the_binding_and_the_answer() {
        let (_dir, path) = file();
        let bindings = Bindings::load(path);
        let later = PushEvent::Other("mentioned".to_string());
        let bound = bindings
            .register(
                params("t", vec![PushEvent::Lost, later, PushEvent::Failed]),
                None,
                None,
            )
            .await
            .expect("an unknown event does not refuse the register");
        assert_eq!(bound, [PushEvent::Lost, PushEvent::Failed]);
        assert_eq!(bindings.targets(&PushEvent::Lost).await[0].events, bound);
    }

    #[tokio::test]
    async fn the_binding_count_and_field_lengths_are_capped() {
        let (_dir, path) = file();
        let bindings = Bindings::load(path);
        for n in 0..MAX_BINDINGS {
            bindings
                .register(params(&format!("t{n}"), vec![PushEvent::Lost]), None, None)
                .await
                .expect("within the cap");
        }
        let refusal = bindings
            .register(params("one-more", vec![]), None, None)
            .await
            .map_err(RpcError::from)
            .expect_err("the table is full");
        assert_eq!(
            refusal.data,
            Some(serde_json::json!({"reason": "tooManyBindings", "limit": 32}))
        );
        bindings
            .register(
                params("t0", vec![PushEvent::Lost, PushEvent::Lost]),
                None,
                None,
            )
            .await
            .expect("re-registering a held token is not a new binding");
        assert_eq!(
            count(bindings.targets(&PushEvent::Lost).await.len()),
            MAX_BINDINGS
        );
        let t0 = bindings
            .targets(&PushEvent::Lost)
            .await
            .into_iter()
            .find(|binding| binding.send_token == "t0")
            .expect("kept");
        assert_eq!(t0.events, vec![PushEvent::Lost]);

        let (_dir, path) = file();
        let bindings = Bindings::load(path);
        let over = "x".repeat(2049);
        let refusal = bindings
            .register(params(&over, vec![]), None, None)
            .await
            .map_err(RpcError::from)
            .expect_err("the token is too long");
        assert_eq!(
            refusal.data,
            Some(serde_json::json!({
                "reason": "tooLarge", "what": "sendToken", "limit": 512, "size": 2049,
            }))
        );
        let mut long_url = params("t", vec![]);
        long_url.push_url = over;
        let refusal = bindings
            .register(long_url, None, None)
            .await
            .map_err(RpcError::from)
            .expect_err("the URL is too long");
        assert_eq!(
            refusal.data,
            Some(serde_json::json!({
                "reason": "tooLarge", "what": "pushUrl", "limit": 2048, "size": 2049,
            }))
        );
    }

    #[tokio::test]
    async fn a_device_leaving_the_paired_set_takes_its_bindings_with_it() {
        let (dir, path) = file();
        let store = DeviceStore::open(&dir.path().join(uniji_server::devices::DEVICES_FILE))
            .expect("opens");
        let phone_a = store.provision("a", "token-a").expect("provisions");
        let phone_b = store.provision("b", "token-b").expect("provisions");
        let bindings = Bindings::load(path.clone());
        for (token, owner) in [
            ("a", Some(phone_a.clone())),
            ("b", Some(phone_b)),
            ("local", None),
        ] {
            bindings
                .register(params(token, vec![PushEvent::Lost]), owner, Some(&store))
                .await
                .expect("written");
        }
        store.revoke(&phone_a.to_string()).expect("revokes");
        bindings.keep_paired(&store).await.expect("written");
        let mut kept: Vec<String> = Bindings::load(path)
            .targets(&PushEvent::Lost)
            .await
            .into_iter()
            .map(|binding| binding.send_token)
            .collect();
        kept.sort();
        assert_eq!(kept, ["b", "local"]);
    }

    #[tokio::test]
    async fn an_unreadable_device_store_drops_no_binding() {
        let (dir, path) = file();
        let devices = dir.path().join(uniji_server::devices::DEVICES_FILE);
        let store = DeviceStore::open(&devices).expect("opens");
        let phone = store.provision("a", "token-a").expect("provisions");
        let bindings = Bindings::load(path);
        bindings
            .register(
                params("a", vec![PushEvent::Lost]),
                Some(phone),
                Some(&store),
            )
            .await
            .expect("written");
        std::fs::write(&devices, "{ not json").expect("written");
        assert!(bindings.keep_paired(&store).await.is_err());
        assert_eq!(bindings.targets(&PushEvent::Lost).await.len(), 1);
    }

    #[tokio::test]
    async fn a_device_outside_the_paired_set_cannot_register() {
        let (dir, path) = file();
        let devices = dir.path().join(uniji_server::devices::DEVICES_FILE);
        let store = DeviceStore::open(&devices).expect("opens");
        let phone = store.provision("a", "token-a").expect("provisions");
        let other = store.provision("b", "token-b").expect("provisions");
        let bindings = Bindings::load(path);
        assert!(matches!(
            bindings
                .register(
                    params("no-store", vec![PushEvent::Lost]),
                    Some(phone.clone()),
                    None
                )
                .await,
            Err(Refused::NotPaired)
        ));
        store.revoke(&phone.to_string()).expect("revokes");
        let refusal = bindings
            .register(
                params("revoked", vec![PushEvent::Lost]),
                Some(phone),
                Some(&store),
            )
            .await
            .map_err(RpcError::from)
            .expect_err("the device was revoked");
        assert_eq!(refusal.reason(), Some("accessRevoked"));
        assert!(bindings.targets(&PushEvent::Lost).await.is_empty());
        std::fs::write(&devices, "{ not json").expect("written");
        assert!(matches!(
            bindings
                .register(params("unreadable", vec![]), Some(other), Some(&store))
                .await,
            Err(Refused::Devices(_))
        ));
    }

    #[tokio::test]
    async fn a_binding_keeps_its_stored_spelling_of_an_event_the_wire_renamed() {
        let (_dir, path) = file();
        std::fs::write(
            &path,
            r#"{"collapseSecret":"00","devicesRecorded":true,"bindings":[{"pushUrl":"https://push.example","sendToken":"old","events":["needs_you","lost"]}]}"#,
        )
        .expect("written");
        let bindings = Bindings::load(path.clone());
        assert_eq!(bindings.targets(&PushEvent::NeedsUser).await.len(), 1);
        bindings
            .register(params("new", vec![PushEvent::NeedsUser]), None, None)
            .await
            .expect("written");
        let kept: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).expect("reads")).expect("parses");
        assert_eq!(
            kept["bindings"][0]["events"],
            serde_json::json!(["needs_you", "lost"])
        );
        assert_eq!(
            kept["bindings"][1]["events"],
            serde_json::json!(["needs_you"])
        );
    }

    #[tokio::test]
    async fn a_file_from_before_devices_were_recorded_drops_its_bindings_once() {
        let (_dir, path) = file();
        std::fs::write(
            &path,
            r#"{"collapseSecret":"00","bindings":[{"pushUrl":"https://push.example","sendToken":"old","events":["lost"]}]}"#,
        )
        .expect("written");
        let bindings = Bindings::load(path.clone());
        assert!(bindings.targets(&PushEvent::Lost).await.is_empty());
        bindings
            .register(params("new", vec![PushEvent::Lost]), None, None)
            .await
            .expect("written");
        assert_eq!(
            Bindings::load(path).targets(&PushEvent::Lost).await.len(),
            1
        );
    }

    #[tokio::test]
    async fn the_file_is_private() {
        let (_dir, path) = file();
        Bindings::load(path.clone())
            .register(params("t", vec![]), None, None)
            .await
            .expect("written");
        let mode = std::fs::metadata(&path)
            .expect("exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[tokio::test]
    async fn a_corrupt_binding_file_starts_empty() {
        let (_dir, path) = file();
        std::fs::write(&path, "{ not json").expect("written");
        let bindings = Bindings::load(path);
        assert!(bindings.targets(&PushEvent::Lost).await.is_empty());
    }

    #[tokio::test]
    async fn collapse_id_is_stable_keyed_and_within_the_service_limit() {
        let (_dir, path) = file();
        let bindings = Bindings::load(path.clone());
        let id = bindings.collapse_id("claude:1:session").await;
        assert_eq!(id, bindings.collapse_id("claude:1:session").await);
        assert_ne!(id, bindings.collapse_id("claude:1:other").await);
        assert!(id.len() <= 64);
        assert!(!id.contains("claude"));

        let (_other_dir, other) = file();
        assert_ne!(
            id,
            Bindings::load(other).collapse_id("claude:1:session").await
        );
    }
}
