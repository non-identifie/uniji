//! Orca's E2EE v2: the hello and ready, the transcript both sides hash, the key schedule, and the
//! frames sealed under it. The Orca backend page § Pairing and E2EE

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use crypto_secretbox::aead::{Aead, KeyInit as _};
use crypto_secretbox::{Key, Nonce, XSalsa20Poly1305};
use curve25519_dalek::montgomery::MontgomeryPoint;
use hmac::{Hmac, KeyInit as _, Mac as _};
use salsa20::cipher::consts::U10;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

const PROTOCOL: &str = "orca-mobile-e2ee";
const TRANSCRIPT_DOMAIN: &str = "orca-mobile-e2ee/v2/transcript";
const SALT_LABEL: &[u8] = b"orca-mobile-e2ee/v2/salt\0";
const INFO_LABEL: &[u8] = b"orca-mobile-e2ee/v2/session\0";
const FRAME_VERSION: u8 = 2;
const NONCE_LENGTH: usize = 24;
const TAG_LENGTH: usize = 16;
const HEADER_LENGTH: usize = 32 + 1 + 1 + 8;

pub(crate) type Bytes32 = [u8; 32];

/// Orca names the client the mobile side and the host the desktop side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    ToHost,
    ToClient,
}

impl Direction {
    fn byte(self) -> u8 {
        match self {
            Self::ToHost => 0,
            Self::ToClient => 1,
        }
    }
}

/// A text frame's payload travels base64 in a WebSocket text frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadKind {
    Text,
    #[cfg_attr(not(test), allow(dead_code))]
    Binary,
}

impl PayloadKind {
    fn byte(self) -> u8 {
        match self {
            Self::Text => 0,
            Self::Binary => 1,
        }
    }
}

/// Only a direct connection is spoken: the relay needs a host signed in to Orca's account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Context {
    protocol: String,
    initiator: String,
    responder: String,
    transport: String,
}

impl Context {
    fn direct() -> Self {
        Self {
            protocol: PROTOCOL.into(),
            initiator: "mobile".into(),
            responder: "desktop".into(),
            transport: "direct".into(),
        }
    }
}

/// Offering no cipher list keeps the host on XSalsa20-Poly1305.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Offered {
    framing: Vec<u32>,
    payload_kinds: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Selection {
    framing: u32,
    payload_kinds: Vec<String>,
}

fn text_and_binary() -> Vec<String> {
    vec!["text".into(), "binary".into()]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Hello {
    #[serde(rename = "type")]
    kind: String,
    v: u32,
    client_public_key_b64: String,
    client_nonce_b64: String,
    capabilities: Offered,
    context: Context,
}

#[cfg(any(test, feature = "testing"))]
impl Hello {
    pub(crate) fn client_public_key(&self) -> Option<Bytes32> {
        decode32(&self.client_public_key_b64)
    }

    pub(crate) fn client_nonce(&self) -> Option<Bytes32> {
        decode32(&self.client_nonce_b64)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Ready {
    #[serde(rename = "type")]
    kind: String,
    v: u32,
    desktop_public_key_b64: String,
    client_nonce_b64: String,
    desktop_nonce_b64: String,
    selection: Selection,
    context: Context,
}

#[cfg(any(test, feature = "testing"))]
impl Ready {
    pub(crate) fn answering(hello: &Hello, host_public: &Bytes32, desktop_nonce: &Bytes32) -> Self {
        Self {
            kind: "e2ee_ready".into(),
            v: 2,
            desktop_public_key_b64: STANDARD.encode(host_public),
            client_nonce_b64: hello.client_nonce_b64.clone(),
            desktop_nonce_b64: STANDARD.encode(desktop_nonce),
            selection: Selection {
                framing: 2,
                payload_kinds: text_and_binary(),
            },
            context: hello.context.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ReadyError {
    #[error("the host's key {found} is not the paired key {pinned}")]
    HostKeyMismatch { pinned: String, found: String },
    #[error("the host's e2ee_ready does not answer this hello: {0}")]
    Malformed(&'static str),
}

macro_rules! hides_its_keys {
    ($($held:ident),*) => {$(
        impl std::fmt::Debug for $held {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.debug_struct(stringify!($held)).finish_non_exhaustive()
            }
        }
    )*};
}

hides_its_keys!(Schedule, ClientHandshake, Framer);

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Schedule {
    pub(crate) to_host: Bytes32,
    pub(crate) to_client: Bytes32,
    pub(crate) session_id: Bytes32,
    pub(crate) transcript_hash: Bytes32,
}

impl Schedule {
    pub(crate) fn transcript_hash_b64(&self) -> String {
        STANDARD.encode(self.transcript_hash)
    }
}

pub(crate) struct ClientHandshake {
    secret: Bytes32,
    client_nonce: Bytes32,
    pinned: Bytes32,
    hello: Hello,
}

impl ClientHandshake {
    pub(crate) fn new(pinned: Bytes32, secret: Bytes32, client_nonce: Bytes32) -> Self {
        let hello = Hello {
            kind: "e2ee_hello".into(),
            v: 2,
            client_public_key_b64: STANDARD.encode(public_key(&secret)),
            client_nonce_b64: STANDARD.encode(client_nonce),
            capabilities: Offered {
                framing: vec![2],
                payload_kinds: text_and_binary(),
            },
            context: Context::direct(),
        };
        Self {
            secret,
            client_nonce,
            pinned,
            hello,
        }
    }

    pub(crate) fn hello(&self) -> &Hello {
        &self.hello
    }

    pub(crate) fn accept(&self, ready: &Ready) -> Result<Schedule, ReadyError> {
        let found = decode32(&ready.desktop_public_key_b64)
            .ok_or(ReadyError::Malformed("desktopPublicKeyB64"))?;
        if found != self.pinned {
            return Err(ReadyError::HostKeyMismatch {
                pinned: STANDARD.encode(self.pinned),
                found: ready.desktop_public_key_b64.clone(),
            });
        }
        let desktop_nonce =
            decode32(&ready.desktop_nonce_b64).ok_or(ReadyError::Malformed("desktopNonceB64"))?;
        check_answers(&self.hello, ready)?;
        let shared = shared_secret(&self.secret, &self.pinned);
        Ok(schedule(
            &shared,
            &transcript(&self.hello, ready),
            &self.client_nonce,
            &desktop_nonce,
        ))
    }
}

fn check_answers(hello: &Hello, ready: &Ready) -> Result<(), ReadyError> {
    let selected = &ready.selection;
    if ready.kind != "e2ee_ready" || ready.v != 2 {
        return Err(ReadyError::Malformed("type"));
    }
    if ready.client_nonce_b64 != hello.client_nonce_b64 {
        return Err(ReadyError::Malformed("clientNonceB64"));
    }
    if selected.framing != 2 || selected.payload_kinds != hello.capabilities.payload_kinds {
        return Err(ReadyError::Malformed("selection"));
    }
    if ready.context != hello.context {
        return Err(ReadyError::Malformed("context"));
    }
    Ok(())
}

pub(crate) fn public_key(secret: &Bytes32) -> Bytes32 {
    MontgomeryPoint::mul_base_clamped(*secret).to_bytes()
}

/// `NaCl`'s `box.before`, which `HSalsa20`s the X25519 result rather than using it raw.
pub(crate) fn shared_secret(secret: &Bytes32, peer: &Bytes32) -> Bytes32 {
    let point = MontgomeryPoint(*peer).mul_clamped(*secret);
    salsa20::hsalsa::<U10>(point.as_bytes().into(), &[0; 16].into()).into()
}

/// The order and names are Orca's `encodeMobileE2EEV2Transcript`; a relay id is empty here.
pub(crate) fn transcript(hello: &Hello, ready: &Ready) -> Vec<u8> {
    let mut out = Vec::new();
    let mut field = |name: &str, value: &[u8]| {
        prefixed(&mut out, name.as_bytes());
        prefixed(&mut out, value);
    };
    field("domain", TRANSCRIPT_DOMAIN.as_bytes());
    field("mobile-to-desktop.type", hello.kind.as_bytes());
    field("mobile-to-desktop.version", &hello.v.to_be_bytes());
    field(
        "mobile-to-desktop.client-public-key",
        &decode(&hello.client_public_key_b64),
    );
    field(
        "mobile-to-desktop.client-nonce",
        &decode(&hello.client_nonce_b64),
    );
    field(
        "mobile-to-desktop.capabilities.framing",
        &numbers(&hello.capabilities.framing),
    );
    field(
        "mobile-to-desktop.capabilities.payload-kinds",
        &strings(&hello.capabilities.payload_kinds),
    );
    context_fields(&mut field, "mobile-to-desktop", &hello.context);
    field("desktop-to-mobile.type", ready.kind.as_bytes());
    field("desktop-to-mobile.version", &ready.v.to_be_bytes());
    field(
        "desktop-to-mobile.desktop-public-key",
        &decode(&ready.desktop_public_key_b64),
    );
    field(
        "desktop-to-mobile.client-nonce-echo",
        &decode(&hello.client_nonce_b64),
    );
    field(
        "desktop-to-mobile.desktop-nonce",
        &decode(&ready.desktop_nonce_b64),
    );
    field(
        "desktop-to-mobile.selection.framing",
        &ready.selection.framing.to_be_bytes(),
    );
    field(
        "desktop-to-mobile.selection.payload-kinds",
        &strings(&ready.selection.payload_kinds),
    );
    context_fields(&mut field, "desktop-to-mobile", &ready.context);
    out
}

fn context_fields(field: &mut impl FnMut(&str, &[u8]), prefix: &str, context: &Context) {
    for (name, value) in [
        ("protocol", context.protocol.as_str()),
        ("initiator", &context.initiator),
        ("responder", &context.responder),
        ("transport", &context.transport),
        ("relay-host-id", ""),
    ] {
        field(&format!("{prefix}.context.{name}"), value.as_bytes());
    }
}

fn prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend(length(bytes.len()));
    out.extend(bytes);
}

fn length(count: usize) -> [u8; 4] {
    u32::try_from(count).unwrap_or(u32::MAX).to_be_bytes()
}

fn numbers(values: &[u32]) -> Vec<u8> {
    let mut out = length(values.len()).to_vec();
    for value in values {
        out.extend(value.to_be_bytes());
    }
    out
}

fn strings(values: &[String]) -> Vec<u8> {
    let mut out = length(values.len()).to_vec();
    for value in values {
        prefixed(&mut out, value.as_bytes());
    }
    out
}

/// HKDF-SHA256 to 96 bytes, salted with both nonces and bound to the transcript's hash.
pub(crate) fn schedule(
    shared: &Bytes32,
    transcript: &[u8],
    client_nonce: &Bytes32,
    desktop_nonce: &Bytes32,
) -> Schedule {
    let transcript_hash: Bytes32 = Sha256::digest(transcript).into();
    let salt: Bytes32 = Sha256::new()
        .chain_update(SALT_LABEL)
        .chain_update(client_nonce)
        .chain_update(desktop_nonce)
        .finalize()
        .into();
    let prk = hmac(&salt, &[shared]);
    let mut okm = Vec::with_capacity(96);
    let mut previous: Vec<u8> = Vec::new();
    for counter in 1..=3u8 {
        let block = hmac(&prk, &[&previous, INFO_LABEL, &transcript_hash, &[counter]]);
        okm.extend(block);
        previous = block.to_vec();
    }
    let part = |at: usize| -> Bytes32 {
        let mut out = [0; 32];
        out.copy_from_slice(&okm[at..at + 32]);
        out
    };
    Schedule {
        to_host: part(0),
        to_client: part(32),
        session_id: part(64),
        transcript_hash,
    }
}

fn hmac(key: &[u8], parts: &[&[u8]]) -> Bytes32 {
    let mut mac = <Hmac<Sha256>>::new_from_slice(key).unwrap_or_else(|_| unreachable!());
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

/// One direction of one connection. A frame that does not open leaves the counter where it was.
pub(crate) struct Framer {
    key: Bytes32,
    session_id: Bytes32,
    direction: Direction,
    counter: u64,
}

impl Framer {
    pub(crate) fn new(schedule: &Schedule, direction: Direction) -> Self {
        let key = match direction {
            Direction::ToHost => schedule.to_host,
            Direction::ToClient => schedule.to_client,
        };
        Self {
            key,
            session_id: schedule.session_id,
            direction,
            counter: 0,
        }
    }

    pub(crate) fn seal(&mut self, payload: &[u8], kind: PayloadKind) -> Vec<u8> {
        let nonce = self.nonce(kind);
        let mut plaintext = self.header(kind).to_vec();
        plaintext.extend(payload);
        let sealed = XSalsa20Poly1305::new(Key::from_slice(&self.key))
            .encrypt(Nonce::from_slice(&nonce), plaintext.as_slice())
            .unwrap_or_else(|_| unreachable!());
        self.counter += 1;
        let mut out = nonce.to_vec();
        out.extend(sealed);
        out
    }

    pub(crate) fn seal_text(&mut self, text: &str) -> String {
        STANDARD.encode(self.seal(text.as_bytes(), PayloadKind::Text))
    }

    pub(crate) fn open(&mut self, frame: &[u8], kind: PayloadKind) -> Option<Vec<u8>> {
        if frame.len() < NONCE_LENGTH + TAG_LENGTH + HEADER_LENGTH {
            return None;
        }
        let nonce = self.nonce(kind);
        if frame[..NONCE_LENGTH] != nonce {
            return None;
        }
        let plaintext = XSalsa20Poly1305::new(Key::from_slice(&self.key))
            .decrypt(Nonce::from_slice(&nonce), &frame[NONCE_LENGTH..])
            .ok()?;
        if plaintext[..HEADER_LENGTH] != self.header(kind) {
            return None;
        }
        self.counter += 1;
        Some(plaintext[HEADER_LENGTH..].to_vec())
    }

    pub(crate) fn open_text(&mut self, frame: &str) -> Option<String> {
        let bytes = STANDARD.decode(frame).ok()?;
        String::from_utf8(self.open(&bytes, PayloadKind::Text)?).ok()
    }

    fn header(&self, kind: PayloadKind) -> [u8; HEADER_LENGTH] {
        let mut header = [0; HEADER_LENGTH];
        header[..32].copy_from_slice(&self.session_id);
        header[32] = self.direction.byte();
        header[33] = kind.byte();
        header[34..].copy_from_slice(&self.counter.to_be_bytes());
        header
    }

    fn nonce(&self, kind: PayloadKind) -> [u8; NONCE_LENGTH] {
        let mut nonce = [0; NONCE_LENGTH];
        nonce[..12].copy_from_slice(&self.session_id[..12]);
        nonce[12] = FRAME_VERSION;
        nonce[13] = self.direction.byte();
        nonce[14] = kind.byte();
        nonce[16..].copy_from_slice(&self.counter.to_be_bytes());
        nonce
    }
}

fn decode(value: &str) -> Vec<u8> {
    STANDARD.decode(value).unwrap_or_default()
}

pub(crate) fn decode32(value: &str) -> Option<Bytes32> {
    STANDARD.decode(value).ok()?.try_into().ok()
}

pub(crate) fn random32() -> Result<Bytes32, getrandom::Error> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    fn vectors() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/vectors.json")).expect("vectors")
    }

    fn hex32(vectors: &Value, key: &str) -> Bytes32 {
        let bytes = hex(vectors[key].as_str().expect(key));
        bytes.try_into().expect("32 bytes")
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
            .collect()
    }

    fn handshake(vectors: &Value) -> (ClientHandshake, Ready) {
        let host = hex32(vectors, "hostSecretKeyHex");
        let client = ClientHandshake::new(
            public_key(&host),
            hex32(vectors, "clientSecretKeyHex"),
            hex32(vectors, "clientNonceHex"),
        );
        let ready = Ready::answering(
            client.hello(),
            &public_key(&host),
            &hex32(vectors, "desktopNonceHex"),
        );
        (client, ready)
    }

    #[test]
    fn the_hello_and_ready_are_orcas() {
        let vectors = vectors();
        let (client, ready) = handshake(&vectors);

        assert_eq!(
            serde_json::to_value(client.hello()).expect("hello"),
            vectors["hello"]
        );
        assert_eq!(
            serde_json::to_value(&ready).expect("ready"),
            vectors["ready"]
        );
    }

    #[test]
    fn the_transcript_and_key_schedule_are_orcas() {
        let vectors = vectors();
        let (client, ready) = handshake(&vectors);

        assert_eq!(
            transcript(client.hello(), &ready),
            hex(vectors["transcriptHex"].as_str().expect("transcript"))
        );
        assert_eq!(
            shared_secret(
                &hex32(&vectors, "clientSecretKeyHex"),
                &public_key(&hex32(&vectors, "hostSecretKeyHex"))
            ),
            hex32(&vectors, "agreedHex")
        );
        assert_eq!(
            client.accept(&ready).expect("accepted"),
            Schedule {
                to_host: hex32(&vectors, "toHostHex"),
                to_client: hex32(&vectors, "toClientHex"),
                session_id: hex32(&vectors, "sessionIdHex"),
                transcript_hash: hex32(&vectors, "transcriptHashHex"),
            }
        );
    }

    #[test]
    fn frames_seal_and_open_as_orcas_do() {
        let vectors = vectors();
        let (client, ready) = handshake(&vectors);
        let schedule = client.accept(&ready).expect("accepted");

        let mut to_host = Framer::new(&schedule, Direction::ToHost);
        for sealed in vectors["toHost"].as_array().expect("toHost") {
            let plaintext = sealed["plaintext"].as_str().expect("plaintext");
            assert_eq!(to_host.seal_text(plaintext), sealed["frame"]);
        }
        let mut to_client = Framer::new(&schedule, Direction::ToClient);
        let [text, binary] = vectors["toClient"].as_array().expect("toClient").as_slice() else {
            panic!("two frames to the client");
        };
        assert_eq!(
            to_client.open_text(text["frame"].as_str().expect("frame")),
            text["plaintext"].as_str().map(ToString::to_string)
        );
        assert_eq!(
            to_client.open(
                &hex(binary["frameHex"].as_str().expect("frame")),
                PayloadKind::Binary
            ),
            Some(hex(binary["payloadHex"].as_str().expect("payload")))
        );
    }

    #[test]
    fn a_replayed_frame_does_not_open() {
        let vectors = vectors();
        let (client, ready) = handshake(&vectors);
        let schedule = client.accept(&ready).expect("accepted");
        let frame = vectors["toClient"][0]["frame"].as_str().expect("frame");
        let mut to_client = Framer::new(&schedule, Direction::ToClient);

        assert!(to_client.open_text(frame).is_some());
        assert_eq!(to_client.open_text(frame), None);
    }

    #[test]
    fn a_ready_from_another_host_is_refused() {
        let vectors = vectors();
        let (client, _) = handshake(&vectors);
        let impostor = Ready::answering(
            client.hello(),
            &public_key(&[0x55; 32]),
            &hex32(&vectors, "desktopNonceHex"),
        );

        assert!(matches!(
            client.accept(&impostor),
            Err(ReadyError::HostKeyMismatch { .. })
        ));
    }
}
