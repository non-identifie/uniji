//! The devices paired with a listener, and the one-time codes that pair them.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::io::Write as _;
use std::net::{IpAddr, Ipv6Addr};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::listener_token::{constant_time_eq, mint};

/// The store's file name, in the directory that holds the listener's state.
pub const DEVICES_FILE: &str = "devices.json";
const LOCK_FILE: &str = "devices.lock";
/// How long a minted pairing code stays redeemable.
pub const CODE_LIFETIME: Duration = Duration::from_secs(300);
/// How long an expired code is still told from an unknown one.
const EXPIRED_CODE_KEPT: Duration = Duration::from_secs(24 * 60 * 60);
/// Crockford's base32, so a code read aloud or typed has no 0/O or 1/I/L to confuse.
pub(crate) const CODE_ALPHABET: &str = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const CODE_LEN: usize = 10;
/// Refused trades per source within [`CODE_LIFETIME`] before that source is refused outright.
pub const PAIR_FAILURE_LIMIT: usize = 10;
/// The same across every source, so many sources still cannot guess a code in its lifetime.
pub(crate) const PAIR_FAILURE_TOTAL: usize = 10_000;
const NAME_LIMIT: usize = 64;
const UNNAMED: &str = "device";

/// A paired device's id, kept when the device is re-keyed.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DeviceId(String);

impl fmt::Display for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Times are unix seconds. Holds a hash of the device's token, never the token,
/// so a read of the store does not hand out credentials.
#[derive(Clone, Serialize, Deserialize)]
pub struct Device {
    /// The id [`DeviceStore::revoke`] matches before a name.
    pub id: DeviceId,
    /// The name the device gave when it paired, trimmed and capped.
    pub name: String,
    #[serde(default)]
    token_hash: String,
    #[serde(default, skip_serializing)]
    token: Option<String>,
    /// When the device paired.
    pub paired_at: u64,
    /// When one of its tokens was last admitted, `None` until then.
    pub last_seen: Option<u64>,
}

impl Device {
    /// A store written before tokens were hashed holds `token`; it is hashed here.
    fn migrate(&mut self) -> bool {
        let Some(token) = self.token.take() else {
            return false;
        };
        self.token_hash = hash_token(&token);
        true
    }
}

impl fmt::Debug for Device {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Device")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("paired_at", &self.paired_at)
            .field("last_seen", &self.last_seen)
            .finish_non_exhaustive()
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Contents {
    #[serde(default)]
    devices: Vec<Device>,
    #[serde(default)]
    codes: Vec<PendingCode>,
    #[serde(default)]
    expired: Vec<ExpiredCode>,
}

#[derive(Serialize, Deserialize)]
struct PendingCode {
    code: String,
    expires_at: u64,
}

#[derive(Serialize, Deserialize)]
struct ExpiredCode {
    code_hash: String,
    expired_at: u64,
}

/// What a pairing trade answers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Redemption {
    Token(String),
    /// The code is unknown or used, or expired longer ago than [`EXPIRED_CODE_KEPT`].
    Refused,
    /// The code went unused past its [`CODE_LIFETIME`]; counted as a refusal.
    Expired,
    /// Too many codes were refused lately, from this source or from all of them; this
    /// one was not read.
    Throttled,
}

/// Refused trades within the last [`CODE_LIFETIME`], each one counted against its
/// source and against the total.
#[derive(Default)]
struct Refusals {
    total: VecDeque<u64>,
    by_source: HashMap<IpAddr, VecDeque<u64>>,
}

impl Refusals {
    fn throttled(&mut self, source: IpAddr, now: u64) -> bool {
        self.forget_before(now);
        self.total.len() >= PAIR_FAILURE_TOTAL
            || self
                .by_source
                .get(&source_key(source))
                .is_some_and(|refused| refused.len() >= PAIR_FAILURE_LIMIT)
    }

    fn refuse(&mut self, source: IpAddr, now: u64) {
        self.forget_before(now);
        self.total.push_back(now);
        self.by_source
            .entry(source_key(source))
            .or_default()
            .push_back(now);
    }

    /// Every source's entry is also in `total`, so the map shrinks only when `total` does.
    fn forget_before(&mut self, now: u64) {
        let before = self.total.len();
        forget_before(&mut self.total, now);
        if self.total.len() < before {
            self.by_source.retain(|_, refused| {
                forget_before(refused, now);
                !refused.is_empty()
            });
        }
    }
}

/// One host can hold a whole IPv6 /64, so it is counted as one source.
fn source_key(source: IpAddr) -> IpAddr {
    match source {
        IpAddr::V6(address) => match address.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(Ipv6Addr::from_bits(
                address.to_bits() & !u128::from(u64::MAX),
            )),
        },
        IpAddr::V4(_) => source,
    }
}

type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// One file shared by the server, which redeems and admits, and the CLI, which
/// mints codes and revokes; every write holds `devices.lock` across its read.
#[derive(Clone)]
pub struct DeviceStore {
    path: PathBuf,
    clock: Clock,
    refusals: Arc<Mutex<Refusals>>,
}

impl fmt::Debug for DeviceStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeviceStore")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl DeviceStore {
    /// Creates an empty store when absent, and rewrites an existing one only to
    /// hash tokens a store written before hashing holds in clear.
    ///
    /// # Errors
    ///
    /// When the lock file cannot be opened or locked, an existing store cannot be read or
    /// parsed, or a store to create cannot be written.
    pub fn open(path: &Path) -> Result<Self> {
        let store = Self {
            path: path.to_path_buf(),
            clock: Arc::new(unix_now),
            refusals: Arc::default(),
        };
        let _lock = store.lock()?;
        if !path.exists() {
            store.write(&Contents::default())?;
        } else if let (contents, true) = store.read_migrating()? {
            store.write(&contents)?;
        }
        Ok(store)
    }

    /// This store reading the time, in unix seconds, from `clock` instead of the system clock.
    #[must_use]
    pub fn with_clock(self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        Self {
            clock: Arc::new(clock),
            ..self
        }
    }

    /// The store's file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Mints a one-time pairing code, redeemable for [`CODE_LIFETIME`].
    ///
    /// # Errors
    ///
    /// When the random source fails, or the store cannot be locked, read or written.
    pub fn mint_code(&self) -> Result<String> {
        let code = mint_code()?;
        self.update(|contents, now| {
            retire_expired(contents, now);
            contents.codes.push(PendingCode {
                code: code.clone(),
                expires_at: now + CODE_LIFETIME.as_secs(),
            });
            Ok(code)
        })
    }

    /// `Ok(None)` for a code that is unknown, used or expired, or a `source` throttled
    /// after too many refused codes.
    ///
    /// # Errors
    ///
    /// When the random source fails, or the store cannot be locked, read or written.
    pub fn redeem(
        &self,
        code: &str,
        name: &str,
        replacing: Option<&str>,
        source: IpAddr,
    ) -> Result<Option<String>> {
        Ok(match self.trade(code, name, replacing, source)? {
            Redemption::Token(token) => Some(token),
            Redemption::Refused | Redemption::Expired | Redemption::Throttled => None,
        })
    }

    /// A `replacing` token that names a device re-keys that device instead of
    /// adding one. A refused or expired code leaves the file unwritten and counts toward
    /// `source`'s [`PAIR_FAILURE_LIMIT`] and the [`PAIR_FAILURE_TOTAL`]; the counts are
    /// read and written under the file lock, so concurrent trades cannot slip past them.
    pub(crate) fn trade(
        &self,
        code: &str,
        name: &str,
        replacing: Option<&str>,
        source: IpAddr,
    ) -> Result<Redemption> {
        let presented = code.trim().to_ascii_uppercase();
        let token = mint()?;
        let id = DeviceId(mint()?[..8].to_string());
        let _lock = self.lock()?;
        if self.refusals().throttled(source, (self.clock)()) {
            return Ok(Redemption::Throttled);
        }
        let mut refusal = Redemption::Refused;
        let redeemed = self.change_if(|contents, now| {
            retire_expired(contents, now);
            let Some(index) = contents.codes.iter().position(|pending| {
                constant_time_eq(pending.code.as_bytes(), presented.as_bytes())
            }) else {
                if has_expired(contents, &presented) {
                    refusal = Redemption::Expired;
                }
                return Ok(None);
            };
            contents.codes.swap_remove(index);
            match replacing.and_then(|old| find_token(&contents.devices, old)) {
                Some(index) => contents.devices[index].token_hash = hash_token(&token),
                None => contents.devices.push(Device {
                    id,
                    name: device_name(name),
                    token_hash: hash_token(&token),
                    token: None,
                    paired_at: now,
                    last_seen: None,
                }),
            }
            Ok(Some(token))
        })?;
        Ok(redeemed.map_or_else(
            || {
                self.refusals().refuse(source, (self.clock)());
                refusal
            },
            Redemption::Token,
        ))
    }

    fn refusals(&self) -> std::sync::MutexGuard<'_, Refusals> {
        self.refusals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Records when the device was last seen. A store that cannot be read admits
    /// nobody, and a refused token leaves the file unwritten.
    pub fn admit(&self, token: &str) -> Option<DeviceId> {
        let admitted = self.update_if(|contents, now| {
            Ok(find_token(&contents.devices, token).map(|index| {
                let device = &mut contents.devices[index];
                device.last_seen = Some(now);
                device.id.clone()
            }))
        });
        admitted.unwrap_or_else(|error| {
            tracing::warn!(store = %self.path.display(), "paired devices unreadable; refusing: {error:#}");
            None
        })
    }

    /// Pairs a device named `name` under a token the caller minted, with no code.
    ///
    /// # Errors
    ///
    /// When the random source fails, or the store cannot be locked, read or written.
    pub fn provision(&self, name: &str, token: &str) -> Result<DeviceId> {
        let id = DeviceId(mint()?[..8].to_string());
        self.update(|contents, now| {
            contents.devices.push(Device {
                id: id.clone(),
                name: device_name(name),
                token_hash: hash_token(token),
                token: None,
                paired_at: now,
                last_seen: None,
            });
            Ok(id)
        })
    }

    /// Every paired device.
    ///
    /// # Errors
    ///
    /// When the store cannot be read or parsed.
    pub fn list(&self) -> Result<Vec<Device>> {
        Ok(self.read()?.devices)
    }

    /// The id of every paired device.
    ///
    /// # Errors
    ///
    /// When the store cannot be read or parsed.
    pub fn ids(&self) -> Result<HashSet<DeviceId>> {
        Ok(self
            .read()?
            .devices
            .into_iter()
            .map(|device| device.id)
            .collect())
    }

    /// Matches an id exactly, else a name exactly, refusing a name two devices share.
    ///
    /// # Errors
    ///
    /// When `who` is a name several devices share, or the store cannot be locked, read or
    /// written.
    pub fn revoke(&self, who: &str) -> Result<Option<Device>> {
        self.update(|contents, _| {
            let Some(index) = pick(&contents.devices, who)? else {
                return Ok(None);
            };
            Ok(Some(contents.devices.remove(index)))
        })
    }

    fn update<T>(&self, change: impl FnOnce(&mut Contents, u64) -> Result<T>) -> Result<T> {
        let _lock = self.lock()?;
        let mut contents = self.read()?;
        let out = change(&mut contents, (self.clock)())?;
        self.write(&contents)?;
        Ok(out)
    }

    /// [`Self::update`] for a change whose `None` means it changed nothing worth
    /// keeping, which is then never written.
    fn update_if<T>(
        &self,
        change: impl FnOnce(&mut Contents, u64) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let _lock = self.lock()?;
        self.change_if(change)
    }

    /// [`Self::update_if`] for a caller already holding the lock.
    fn change_if<T>(
        &self,
        change: impl FnOnce(&mut Contents, u64) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let mut contents = self.read()?;
        let out = change(&mut contents, (self.clock)())?;
        if out.is_some() {
            self.write(&contents)?;
        }
        Ok(out)
    }

    /// Released when the returned file drops.
    fn lock(&self) -> Result<std::fs::File> {
        let path = self.path.with_file_name(LOCK_FILE);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("opening {}", path.display()))?;
        file.lock()
            .with_context(|| format!("locking {}", path.display()))?;
        Ok(file)
    }

    fn read(&self) -> Result<Contents> {
        Ok(self.read_migrating()?.0)
    }

    /// Also answers whether a token was found in clear and hashed.
    fn read_migrating(&self) -> Result<(Contents, bool)> {
        let bytes = std::fs::read(&self.path)
            .with_context(|| format!("reading the paired devices at {}", self.path.display()))?;
        let mut contents: Contents = serde_json::from_slice(&bytes)
            .with_context(|| format!("parsing the paired devices at {}", self.path.display()))?;
        let migrated = contents
            .devices
            .iter_mut()
            .fold(false, |any, device| device.migrate() | any);
        Ok((contents, migrated))
    }

    fn write(&self, contents: &Contents) -> Result<()> {
        let staged = self.path.with_extension("writing");
        let _ = std::fs::remove_file(&staged);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staged)
            .with_context(|| format!("creating {}", staged.display()))?;
        file.write_all(&serde_json::to_vec_pretty(contents)?)
            .with_context(|| format!("writing {}", staged.display()))?;
        std::fs::rename(&staged, &self.path)
            .with_context(|| format!("replacing the paired devices at {}", self.path.display()))
    }
}

fn pick(devices: &[Device], who: &str) -> Result<Option<usize>> {
    if let Some(index) = devices.iter().position(|device| device.id.0 == who) {
        return Ok(Some(index));
    }
    let named: Vec<&Device> = devices.iter().filter(|device| device.name == who).collect();
    match named.as_slice() {
        [] => Ok(None),
        [_] => Ok(devices.iter().position(|device| device.name == who)),
        several => {
            let ids: Vec<String> = several.iter().map(|device| device.id.to_string()).collect();
            bail!(
                "{who} names {} devices: revoke one by id ({})",
                ids.len(),
                ids.join(", ")
            )
        }
    }
}

fn find_token(devices: &[Device], token: &str) -> Option<usize> {
    if token.is_empty() {
        return None;
    }
    let presented = hash_token(token);
    devices
        .iter()
        .position(|device| constant_time_eq(device.token_hash.as_bytes(), presented.as_bytes()))
}

fn has_expired(contents: &Contents, code: &str) -> bool {
    let presented = hash_token(code);
    contents
        .expired
        .iter()
        .any(|expired| constant_time_eq(expired.code_hash.as_bytes(), presented.as_bytes()))
}

/// A token is 256 random bits, so a fast hash leaves nothing to brute-force; an expired code,
/// which is shorter, opens nothing.
fn hash_token(token: &str) -> String {
    data_encoding::HEXLOWER.encode(&Sha256::digest(token.as_bytes()))
}

fn forget_before(refused: &mut VecDeque<u64>, now: u64) {
    let since = now.saturating_sub(CODE_LIFETIME.as_secs());
    while refused.front().is_some_and(|at| *at <= since) {
        refused.pop_front();
    }
}

/// Moves each expired code to its hash, and forgets the hashes past [`EXPIRED_CODE_KEPT`].
fn retire_expired(contents: &mut Contents, now: u64) {
    let (pending, expired): (Vec<_>, Vec<_>) = std::mem::take(&mut contents.codes)
        .into_iter()
        .partition(|code| now < code.expires_at);
    contents.codes = pending;
    contents
        .expired
        .extend(expired.into_iter().map(|code| ExpiredCode {
            code_hash: hash_token(&code.code),
            expired_at: code.expires_at,
        }));
    contents
        .expired
        .retain(|code| now < code.expired_at.saturating_add(EXPIRED_CODE_KEPT.as_secs()));
}

fn device_name(name: &str) -> String {
    let name: String = name.trim().chars().take(NAME_LIMIT).collect();
    if name.is_empty() {
        UNNAMED.to_string()
    } else {
        name
    }
}

/// 32 divides 256, so taking each byte modulo the alphabet's length adds no bias.
fn mint_code() -> Result<String> {
    let mut bytes = [0u8; CODE_LEN];
    getrandom::fill(&mut bytes).map_err(|error| anyhow::anyhow!("no random source: {error}"))?;
    let alphabet = CODE_ALPHABET.as_bytes();
    Ok(bytes
        .iter()
        .map(|byte| char::from(alphabet[usize::from(*byte) % alphabet.len()]))
        .collect())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    const HERE: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn peer(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(100, 64, 0, last))
    }

    fn refuse(store: &DeviceStore, source: IpAddr) -> Redemption {
        store.trade("NOTACODE00", "x", None, source).expect("reads")
    }

    fn store_at(dir: &tempfile::TempDir) -> DeviceStore {
        DeviceStore::open(&dir.path().join(DEVICES_FILE)).expect("opens")
    }

    fn clocked(store: DeviceStore, now: &Arc<AtomicU64>) -> DeviceStore {
        let now = Arc::clone(now);
        store.with_clock(move || now.load(Ordering::SeqCst))
    }

    #[test]
    fn open_creates_an_empty_0600_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        let mode = std::fs::metadata(store.path())
            .expect("exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(store.list().expect("lists").is_empty());
    }

    #[test]
    fn a_code_is_10_crockford_chars() {
        let dir = tempfile::tempdir().expect("tempdir");
        let code = store_at(&dir).mint_code().expect("mints");
        assert_eq!(code.len(), 10);
        assert!(code.chars().all(|c| CODE_ALPHABET.contains(c)), "{code}");
    }

    #[test]
    fn a_code_redeems_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        let code = store.mint_code().expect("mints");
        let token = store
            .redeem(&code, "phone", None, HERE)
            .expect("reads")
            .expect("a token");
        assert_eq!(token.len(), 64);
        assert!(token.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(
            store
                .redeem(&code, "phone", None, HERE)
                .expect("reads")
                .is_none()
        );
        let listed = store.list().expect("lists");
        assert_eq!(listed.len(), 1);
        assert_eq!(store.admit(&token), Some(listed[0].id.clone()));
    }

    #[test]
    fn a_code_is_refused_at_its_expiry_instant() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(1_000));
        let store = clocked(store_at(&dir), &now);
        let late = store.mint_code().expect("mints");
        let early = store.mint_code().expect("mints");
        now.store(1_000 + CODE_LIFETIME.as_secs() - 1, Ordering::SeqCst);
        assert!(
            store
                .redeem(&early, "a", None, HERE)
                .expect("reads")
                .is_some()
        );
        now.store(1_000 + CODE_LIFETIME.as_secs(), Ordering::SeqCst);
        assert!(
            store
                .redeem(&late, "b", None, HERE)
                .expect("reads")
                .is_none()
        );
    }

    #[test]
    fn an_expired_code_reads_as_expired_and_a_wrong_one_as_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(1_000));
        let store = clocked(store_at(&dir), &now);
        let code = store.mint_code().expect("mints");
        let trade = || store.trade(&code, "a", None, HERE).expect("reads");
        let expiry = 1_000 + CODE_LIFETIME.as_secs();
        now.store(expiry, Ordering::SeqCst);
        assert_eq!(trade(), Redemption::Expired);
        assert_eq!(refuse(&store, HERE), Redemption::Refused);

        store.mint_code().expect("mints");
        assert_eq!(trade(), Redemption::Expired, "after another mint");

        now.store(expiry + EXPIRED_CODE_KEPT.as_secs() - 1, Ordering::SeqCst);
        assert_eq!(trade(), Redemption::Expired, "until it is forgotten");
        now.store(expiry + EXPIRED_CODE_KEPT.as_secs(), Ordering::SeqCst);
        assert_eq!(trade(), Redemption::Refused, "once forgotten");
    }

    #[test]
    fn a_used_code_reads_as_refused_after_its_lifetime() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(1_000));
        let store = clocked(store_at(&dir), &now);
        let code = store.mint_code().expect("mints");
        let trade = || store.trade(&code, "a", None, HERE).expect("reads");
        assert!(matches!(trade(), Redemption::Token(_)));
        now.store(1_000 + CODE_LIFETIME.as_secs(), Ordering::SeqCst);
        assert_eq!(trade(), Redemption::Refused);
    }

    #[test]
    fn expired_codes_count_against_their_sources_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(1_000));
        let store = clocked(store_at(&dir), &now);
        let code = store.mint_code().expect("mints");
        now.store(1_000 + CODE_LIFETIME.as_secs(), Ordering::SeqCst);
        let trade = |source| store.trade(&code, "a", None, source).expect("reads");
        for _ in 0..PAIR_FAILURE_LIMIT {
            assert_eq!(trade(peer(1)), Redemption::Expired);
        }
        assert_eq!(trade(peer(1)), Redemption::Throttled);
        assert_eq!(trade(peer(2)), Redemption::Expired);
    }

    #[test]
    fn an_expired_code_is_kept_only_as_a_hash() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(1_000));
        let store = clocked(store_at(&dir), &now);
        let code = store.mint_code().expect("mints");
        now.store(1_000 + CODE_LIFETIME.as_secs(), Ordering::SeqCst);
        store.mint_code().expect("mints");
        let written = std::fs::read_to_string(store.path()).expect("reads");
        assert!(!written.contains(&code), "{written}");
        assert!(written.contains(&hash_token(&code)), "{written}");
    }

    #[test]
    fn a_code_redeems_once_under_a_race() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(DEVICES_FILE);
        let code = DeviceStore::open(&path)
            .expect("opens")
            .mint_code()
            .expect("mints");
        let winners: usize = std::thread::scope(|scope| {
            let racers: Vec<_> = (0..8)
                .map(|n| {
                    let (path, code) = (&path, &code);
                    scope.spawn(move || {
                        DeviceStore::open(path)
                            .expect("opens")
                            .redeem(code, &format!("racer {n}"), None, HERE)
                            .expect("reads")
                            .is_some()
                    })
                })
                .collect();
            racers
                .into_iter()
                .map(|racer| usize::from(racer.join().expect("joins")))
                .sum()
        });
        assert_eq!(winners, 1);
    }

    #[test]
    fn admit_refuses_an_unknown_token_and_records_last_seen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(5_000));
        let store = clocked(store_at(&dir), &now);
        store.provision("phone", "s3cret").expect("provisions");
        assert_eq!(store.admit("nope"), None);
        assert_eq!(store.list().expect("lists")[0].last_seen, None);
        now.store(6_000, Ordering::SeqCst);
        assert!(store.admit("s3cret").is_some());
        assert_eq!(store.list().expect("lists")[0].last_seen, Some(6_000));
    }

    fn inode(store: &DeviceStore) -> u64 {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::metadata(store.path()).expect("exists").ino()
    }

    #[test]
    fn a_refused_token_or_code_leaves_the_file_unwritten() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        store.provision("phone", "s3cret").expect("provisions");
        store.mint_code().expect("mints");
        let before = (inode(&store), std::fs::read(store.path()).expect("reads"));
        assert_eq!(store.admit("nope"), None);
        assert!(
            store
                .redeem("NOTACODE00", "x", None, HERE)
                .expect("reads")
                .is_none()
        );
        let after = (inode(&store), std::fs::read(store.path()).expect("reads"));
        assert_eq!(before, after);
    }

    #[test]
    fn a_source_is_throttled_after_the_failure_limit_until_the_window_passes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let now = Arc::new(AtomicU64::new(1_000));
        let store = clocked(store_at(&dir), &now);
        let other_handle = store.clone();
        for _ in 0..PAIR_FAILURE_LIMIT - 1 {
            assert_eq!(refuse(&store, peer(1)), Redemption::Refused);
        }
        assert_eq!(refuse(&other_handle, peer(1)), Redemption::Refused);
        assert_eq!(refuse(&store, peer(1)), Redemption::Throttled);
        now.store(1_000 + CODE_LIFETIME.as_secs(), Ordering::SeqCst);
        assert_eq!(refuse(&store, peer(1)), Redemption::Refused);
    }

    #[test]
    fn wrong_codes_from_one_source_leave_a_good_code_open_to_another() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        for _ in 0..PAIR_FAILURE_LIMIT {
            assert_eq!(refuse(&store, peer(1)), Redemption::Refused);
        }
        let code = store.mint_code().expect("mints");
        assert_eq!(
            store.trade(&code, "x", None, peer(1)).expect("reads"),
            Redemption::Throttled
        );
        assert!(matches!(
            store.trade(&code, "phone", None, peer(2)).expect("reads"),
            Redemption::Token(_)
        ));
    }

    #[test]
    fn every_source_is_throttled_once_refusals_reach_the_total_limit() {
        let mut refusals = Refusals::default();
        let mut sources = (1..).map(|n: u32| IpAddr::V4(Ipv4Addr::from(n)));
        for source in sources.by_ref().take(PAIR_FAILURE_TOTAL) {
            assert!(!refusals.throttled(source, 1_000));
            refusals.refuse(source, 1_000);
        }
        let fresh = sources.next().expect("another source");
        assert!(refusals.throttled(fresh, 1_000));
        assert!(!refusals.throttled(fresh, 1_000 + CODE_LIFETIME.as_secs()));
    }

    #[test]
    fn a_source_the_window_forgot_holds_no_memory() {
        let mut refusals = Refusals::default();
        refusals.refuse(peer(1), 1_000);
        refusals.refuse(peer(2), 1_000 + CODE_LIFETIME.as_secs());
        assert_eq!(refusals.by_source.len(), 1);
    }

    #[test]
    fn addresses_in_one_ipv6_64_share_a_budget() {
        let mut refusals = Refusals::default();
        for host in 0..PAIR_FAILURE_LIMIT {
            let host = u16::try_from(host).expect("small");
            let address = Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0, 0, 0, host);
            refusals.refuse(IpAddr::V6(address), 1_000);
        }
        let same_64 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0xffff, 0, 0, 1));
        let next_64 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 2, 0, 0, 0, 1));
        assert!(refusals.throttled(same_64, 1_000));
        assert!(!refusals.throttled(next_64, 1_000));
    }

    #[test]
    fn an_ipv4_mapped_address_counts_as_its_ipv4_source() {
        let mut refusals = Refusals::default();
        for _ in 0..PAIR_FAILURE_LIMIT {
            refusals.refuse(peer(1), 1_000);
        }
        let mapped = IpAddr::V6(Ipv4Addr::new(100, 64, 0, 1).to_ipv6_mapped());
        assert!(refusals.throttled(mapped, 1_000));
    }

    /// The bound the pairing doc states: every refusal the total allows in a code's
    /// lifetime, all spent on one code, finds it with odds under one in ten billion.
    #[test]
    fn the_total_limit_leaves_a_code_unguessable_within_its_lifetime() {
        let alphabet = f64::from(u32::try_from(CODE_ALPHABET.len()).expect("small"));
        let codes = alphabet.powi(i32::try_from(CODE_LEN).expect("small"));
        let guesses = f64::from(u32::try_from(PAIR_FAILURE_TOTAL).expect("small"));
        assert!(guesses / codes < 1e-10, "{}", guesses / codes);
    }

    #[test]
    fn concurrent_trades_never_pass_the_failure_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        let refused: usize = std::thread::scope(|scope| {
            let racers: Vec<_> = (0..PAIR_FAILURE_LIMIT * 3)
                .map(|_| {
                    let store = store.clone();
                    scope.spawn(move || refuse(&store, peer(1)))
                })
                .collect();
            racers
                .into_iter()
                .map(|racer| usize::from(racer.join().expect("joins") == Redemption::Refused))
                .sum()
        });
        assert_eq!(refused, PAIR_FAILURE_LIMIT);
    }

    #[test]
    fn an_unreadable_store_admits_nobody() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        store.provision("phone", "s3cret").expect("provisions");
        std::fs::write(store.path(), "{").expect("corrupts");
        assert_eq!(store.admit("s3cret"), None);
    }

    #[test]
    fn revoke_by_id_or_unique_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        let mac = store.provision("mac", "t-mac").expect("provisions");
        let one = store.provision("phone", "t-one").expect("provisions");
        let two = store.provision("phone", "t-two").expect("provisions");

        let revoked = store.revoke(&mac.to_string()).expect("revokes");
        assert_eq!(revoked.map(|device| device.id), Some(mac));
        assert_eq!(store.admit("t-mac"), None);
        assert!(store.admit("t-one").is_some());

        let ambiguous = store.revoke("phone").expect_err("two phones");
        let message = format!("{ambiguous:#}");
        assert!(message.contains(&one.to_string()) && message.contains(&two.to_string()));

        assert!(store.revoke("absent").expect("reads").is_none());
        assert_eq!(store.list().expect("lists").len(), 2);
    }

    #[test]
    fn replacing_keeps_id_and_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        let id = store.provision("phone", "old").expect("provisions");
        let code = store.mint_code().expect("mints");
        let new = store
            .redeem(&code, "other", Some("old"), HERE)
            .expect("reads")
            .expect("a token");
        let listed = store.list().expect("lists");
        assert_eq!(listed.len(), 1);
        assert_eq!(
            (listed[0].id.clone(), listed[0].name.as_str()),
            (id.clone(), "phone")
        );
        assert_eq!(store.admit("old"), None);
        assert_eq!(store.admit(&new), Some(id));
    }

    #[test]
    fn the_written_store_never_holds_a_token_in_clear() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        store
            .provision("mac", "provisioned-token")
            .expect("provisions");
        let code = store.mint_code().expect("mints");
        let redeemed = store
            .redeem(&code, "phone", None, HERE)
            .expect("reads")
            .expect("a token");
        assert!(store.admit(&redeemed).is_some());

        let written = std::fs::read_to_string(store.path()).expect("reads");
        assert!(!written.contains("provisioned-token"), "{written}");
        assert!(!written.contains(&redeemed), "{written}");
        assert!(!written.contains("\"token\""), "{written}");
    }

    #[test]
    fn a_store_with_tokens_in_clear_migrates_on_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(DEVICES_FILE);
        let legacy = serde_json::json!({
            "devices": [{
                "id": "abcd1234",
                "name": "phone",
                "token": "legacy-token",
                "paired_at": 1,
                "last_seen": null,
            }],
            "codes": [],
        });
        std::fs::write(&path, legacy.to_string()).expect("writes");

        let store = DeviceStore::open(&path).expect("opens");

        let written = std::fs::read_to_string(&path).expect("reads");
        assert!(!written.contains("legacy-token"), "{written}");
        assert_eq!(
            store.admit("legacy-token").map(|id| id.to_string()),
            Some("abcd1234".to_string())
        );
        assert_eq!(store.admit("other"), None);
    }

    #[test]
    fn a_store_that_cannot_be_parsed_fails_to_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(DEVICES_FILE);
        std::fs::write(&path, "not json").expect("writes");

        assert!(DeviceStore::open(&path).is_err());
        assert_eq!(std::fs::read_to_string(&path).expect("reads"), "not json");
    }

    #[test]
    fn the_debug_form_never_shows_a_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = store_at(&dir);
        store
            .provision("phone", "s3cret-token")
            .expect("provisions");
        let shown = format!("{:?}", store.list().expect("lists")[0]);
        assert!(!shown.contains("s3cret-token"), "{shown}");
    }
}
