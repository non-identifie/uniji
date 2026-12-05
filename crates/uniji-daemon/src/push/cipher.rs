//! Web Push message encryption, RFC 8291: one `aes128gcm` record (RFC 8188) the
//! push service carries and cannot read.

use data_encoding::BASE64URL_NOPAD;
use ring::aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::agreement::{ECDH_P256, EphemeralPrivateKey, UnparsedPublicKey, agree_ephemeral};
use ring::hkdf::{HKDF_SHA256, KeyType, Salt};
use ring::rand::{SecureRandom, SystemRandom};
use uniji_protocol::push::PushKey;

const PUBLIC_KEY_BYTES: usize = 65;
const AUTH_BYTES: usize = 16;
const SALT_BYTES: usize = 16;
const RECORD_SIZE: u32 = 4096;
const LAST_RECORD: u8 = 0x02;
const TAG_BYTES: usize = 16;
const HEADER_BYTES: usize = SALT_BYTES + 4 + 1 + PUBLIC_KEY_BYTES;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(super) enum CipherError {
    #[error("p256dh is not a base64url uncompressed P-256 point")]
    PublicKey,
    #[error("auth is not 16 base64url bytes")]
    Auth,
    #[error("the plaintext does not fit one record")]
    TooLong,
    #[error("the encryption failed")]
    Crypto,
}

pub(super) struct Recipient {
    public_key: [u8; PUBLIC_KEY_BYTES],
    auth: [u8; AUTH_BYTES],
}

impl Recipient {
    pub(super) fn parse(key: &PushKey) -> Result<Self, CipherError> {
        let public_key: [u8; PUBLIC_KEY_BYTES] = BASE64URL_NOPAD
            .decode(key.p256dh.as_bytes())
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .filter(|bytes: &[u8; PUBLIC_KEY_BYTES]| bytes[0] == 0x04)
            .ok_or(CipherError::PublicKey)?;
        let auth = BASE64URL_NOPAD
            .decode(key.auth.as_bytes())
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(CipherError::Auth)?;
        let probe = EphemeralPrivateKey::generate(&ECDH_P256, &SystemRandom::new())
            .map_err(|_| CipherError::Crypto)?;
        agree_ephemeral(
            probe,
            &UnparsedPublicKey::new(&ECDH_P256, public_key),
            |_| (),
        )
        .map_err(|_| CipherError::PublicKey)?;
        Ok(Self { public_key, auth })
    }

    /// The record, base64url without padding, ready for the push request's `ciphertext`.
    pub(super) fn encrypt(&self, plaintext: &[u8]) -> Result<String, CipherError> {
        let rng = SystemRandom::new();
        let mut salt = [0u8; SALT_BYTES];
        rng.fill(&mut salt).map_err(|_| CipherError::Crypto)?;
        let sender =
            EphemeralPrivateKey::generate(&ECDH_P256, &rng).map_err(|_| CipherError::Crypto)?;
        self.seal(sender, salt, plaintext)
            .map(|record| BASE64URL_NOPAD.encode(&record))
    }

    fn seal(
        &self,
        sender: EphemeralPrivateKey,
        salt: [u8; SALT_BYTES],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CipherError> {
        if plaintext.len() + 1 + TAG_BYTES > RECORD_SIZE as usize {
            return Err(CipherError::TooLong);
        }
        let sender_public = sender
            .compute_public_key()
            .map_err(|_| CipherError::Crypto)?;
        let peer = UnparsedPublicKey::new(&ECDH_P256, self.public_key);
        let mut key_info = b"WebPush: info\0".to_vec();
        key_info.extend_from_slice(&self.public_key);
        key_info.extend_from_slice(sender_public.as_ref());
        let ikm = agree_ephemeral(sender, &peer, |ecdh_secret| {
            expand::<32>(&self.auth, ecdh_secret, &key_info)
        })
        .map_err(|_| CipherError::PublicKey)??;
        let cek = expand::<16>(&salt, &ikm, b"Content-Encoding: aes128gcm\0")?;
        let nonce = expand::<12>(&salt, &ikm, b"Content-Encoding: nonce\0")?;

        let mut body = plaintext.to_vec();
        body.push(LAST_RECORD);
        let key =
            LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &cek).map_err(|_| CipherError::Crypto)?);
        key.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::empty(), &mut body)
            .map_err(|_| CipherError::Crypto)?;

        let mut record = Vec::with_capacity(HEADER_BYTES + body.len());
        record.extend_from_slice(&salt);
        record.extend_from_slice(&RECORD_SIZE.to_be_bytes());
        record.push(u8::try_from(PUBLIC_KEY_BYTES).map_err(|_| CipherError::Crypto)?);
        record.extend_from_slice(sender_public.as_ref());
        record.extend_from_slice(&body);
        Ok(record)
    }
}

/// How many base64url characters a plaintext of `len` bytes encrypts to.
pub(super) const fn ciphertext_chars(len: usize) -> usize {
    let record = HEADER_BYTES + len + 1 + TAG_BYTES;
    (record * 4).div_ceil(3)
}

struct Len(usize);

impl KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

fn expand<const N: usize>(salt: &[u8], ikm: &[u8], info: &[u8]) -> Result<[u8; N], CipherError> {
    let mut out = [0u8; N];
    Salt::new(HKDF_SHA256, salt)
        .extract(ikm)
        .expand(&[info], Len(N))
        .and_then(|okm| okm.fill(&mut out))
        .map_err(|_| CipherError::Crypto)?;
    Ok(out)
}

/// The phone's side, for tests that read what the daemon sent.
#[cfg(any(test, feature = "testing"))]
// A fixture for tests, where a scalar outside P-256's order is a broken test key.
#[allow(clippy::expect_used)]
pub mod phone {
    use super::{
        AES_128_GCM, AUTH_BYTES, Aad, BASE64URL_NOPAD, ECDH_P256, EphemeralPrivateKey,
        HEADER_BYTES, LAST_RECORD, LessSafeKey, Nonce, PUBLIC_KEY_BYTES, PushKey, SALT_BYTES,
        TAG_BYTES, UnboundKey, UnparsedPublicKey, agree_ephemeral, expand,
    };

    #[allow(deprecated)] // Ring's only way to import an ECDH private key.
    fn private_key(private: &[u8; 32]) -> EphemeralPrivateKey {
        let rng = ring::test::rand::FixedSliceRandom { bytes: private };
        EphemeralPrivateKey::generate(&ECDH_P256, &rng).expect("a P-256 scalar")
    }

    /// # Panics
    ///
    /// On a scalar outside P-256's order, which no test key is.
    pub fn key(private: &[u8; 32], auth: &[u8; AUTH_BYTES]) -> PushKey {
        let public = private_key(private)
            .compute_public_key()
            .expect("a public key");
        PushKey {
            p256dh: BASE64URL_NOPAD.encode(public.as_ref()),
            auth: BASE64URL_NOPAD.encode(auth),
        }
    }

    /// `None` for anything that is not one record sealed to this key.
    pub fn decrypt(
        ciphertext: &str,
        private: &[u8; 32],
        auth: &[u8; AUTH_BYTES],
    ) -> Option<Vec<u8>> {
        let record = BASE64URL_NOPAD.decode(ciphertext.as_bytes()).ok()?;
        if record.len() < HEADER_BYTES + TAG_BYTES || usize::from(record[20]) != PUBLIC_KEY_BYTES {
            return None;
        }
        let (salt, rest) = record.split_at(SALT_BYTES);
        let sender_public = &rest[5..5 + PUBLIC_KEY_BYTES];
        let receiver = private_key(private);
        let receiver_public = receiver.compute_public_key().ok()?;
        let mut key_info = b"WebPush: info\0".to_vec();
        key_info.extend_from_slice(receiver_public.as_ref());
        key_info.extend_from_slice(sender_public);
        let ikm = agree_ephemeral(
            receiver,
            &UnparsedPublicKey::new(&ECDH_P256, sender_public),
            |ecdh_secret| expand::<32>(auth, ecdh_secret, &key_info),
        )
        .ok()?
        .ok()?;
        let cek = expand::<16>(salt, &ikm, b"Content-Encoding: aes128gcm\0").ok()?;
        let nonce = expand::<12>(salt, &ikm, b"Content-Encoding: nonce\0").ok()?;
        let key = LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &cek).ok()?);
        let mut body = record[HEADER_BYTES..].to_vec();
        let opened = key
            .open_in_place(Nonce::assume_unique_for_key(nonce), Aad::empty(), &mut body)
            .ok()?;
        let end = opened.iter().rposition(|&byte| byte != 0)?;
        (opened[end] == LAST_RECORD).then(|| opened[..end].to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b64(text: &str) -> Vec<u8> {
        BASE64URL_NOPAD
            .decode(text.replace(char::is_whitespace, "").as_bytes())
            .expect("base64url")
    }

    /// RFC 8291 § 5 and Appendix A.
    const UA_PUBLIC: &str =
        "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcx aOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4";
    const AUTH: &str = "BTBZMqHH6r4Tts7J_aSIgg";
    const AS_PRIVATE: &str = "yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw";
    const SALT: &str = "DGv6ra1nlYgDCS1FRnbzlw";
    const PLAINTEXT: &str = "When I grow up, I want to be a watermelon";
    const RECORD: &str = "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27ml \
        mlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPT \
        pK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN";

    fn recipient() -> Recipient {
        Recipient::parse(&PushKey {
            p256dh: UA_PUBLIC.replace(' ', ""),
            auth: AUTH.to_string(),
        })
        .expect("the RFC's key parses")
    }

    #[test]
    fn the_record_matches_rfc_8291s_example_byte_for_byte() {
        let as_private = b64(AS_PRIVATE);
        #[allow(deprecated)]
        // Ring's only way to fix an ephemeral key, needed to replay the RFC's.
        let rng = ring::test::rand::FixedSliceRandom { bytes: &as_private };
        let sender = EphemeralPrivateKey::generate(&ECDH_P256, &rng).expect("a key");
        let salt: [u8; SALT_BYTES] = b64(SALT).try_into().expect("16 bytes");

        let record = recipient()
            .seal(sender, salt, PLAINTEXT.as_bytes())
            .expect("sealed");

        assert_eq!(record, b64(RECORD));
        assert_eq!(
            BASE64URL_NOPAD.encode(&record).len(),
            ciphertext_chars(PLAINTEXT.len())
        );
    }

    const UA_PRIVATE: &str = "q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94";

    fn ua_private() -> [u8; 32] {
        b64(UA_PRIVATE).try_into().expect("32 bytes")
    }

    fn auth() -> [u8; AUTH_BYTES] {
        b64(AUTH).try_into().expect("16 bytes")
    }

    #[test]
    fn the_phones_side_reads_rfc_8291s_example() {
        let record = BASE64URL_NOPAD.encode(&b64(RECORD));
        assert_eq!(
            phone::decrypt(&record, &ua_private(), &auth()),
            Some(PLAINTEXT.as_bytes().to_vec())
        );
        assert_eq!(
            phone::key(&ua_private(), &auth()).p256dh,
            UA_PUBLIC.replace(' ', "")
        );
    }

    #[test]
    fn a_wrong_key_or_a_flipped_byte_reads_nothing() {
        let record = recipient().encrypt(b"detail").expect("sealed");
        assert!(phone::decrypt(&record, &ua_private(), &auth()).is_some());
        assert_eq!(phone::decrypt(&record, &[7u8; 32], &auth()), None);
        assert_eq!(
            phone::decrypt(&record, &ua_private(), &[0u8; AUTH_BYTES]),
            None
        );
        let mut bytes = BASE64URL_NOPAD
            .decode(record.as_bytes())
            .expect("base64url");
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        let flipped = BASE64URL_NOPAD.encode(&bytes);
        assert_eq!(phone::decrypt(&flipped, &ua_private(), &auth()), None);
        assert_eq!(phone::decrypt("short", &ua_private(), &auth()), None);
    }

    #[test]
    fn two_encryptions_of_one_plaintext_differ() {
        let recipient = recipient();
        let first = recipient.encrypt(b"same").expect("sealed");
        assert_ne!(first, recipient.encrypt(b"same").expect("sealed"));
        assert_eq!(first.len(), ciphertext_chars(4));
    }

    #[test]
    fn a_malformed_key_is_refused_not_trusted() {
        let key = |p256dh: &str, auth: &str| PushKey {
            p256dh: p256dh.to_string(),
            auth: auth.to_string(),
        };
        let off_curve = BASE64URL_NOPAD.encode(&[&[4u8][..], &[1u8; 64]].concat());
        let compressed = BASE64URL_NOPAD.encode(&b64(&UA_PUBLIC.replace(' ', ""))[..33]);
        for (p256dh, auth, error) in [
            ("not base64!", AUTH, CipherError::PublicKey),
            (compressed.as_str(), AUTH, CipherError::PublicKey),
            (off_curve.as_str(), AUTH, CipherError::PublicKey),
            (&UA_PUBLIC.replace(' ', ""), "c2hvcnQ", CipherError::Auth),
        ] {
            assert_eq!(Recipient::parse(&key(p256dh, auth)).err(), Some(error));
        }
    }

    #[test]
    fn a_plaintext_past_one_record_is_refused() {
        let too_long = vec![b'x'; RECORD_SIZE as usize];
        assert_eq!(recipient().encrypt(&too_long), Err(CipherError::TooLong));
    }
}
