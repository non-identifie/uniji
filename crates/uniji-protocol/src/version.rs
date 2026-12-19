//! The Uniji protocol's own version, a `major.minor.patch` string beside ACP's
//! integer. The protocol specification's *Extensibility* page states what each
//! part promises.

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A Uniji protocol version; under 0.x the minor is what peers must agree on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnijiVersion {
    /// 0 while the protocol is a draft.
    pub major: u16,
    /// Under 0.x, moved only by a deliberate cut; from 1.0.0, an addition.
    pub minor: u16,
    /// Any other change, a break included while the version is 0.1.
    pub patch: u16,
}

impl UnijiVersion {
    /// The version `major.minor.patch`.
    #[must_use]
    pub const fn new(major: u16, minor: u16, patch: u16) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }

    /// Whether the protocol is still a draft, every surface free to break with the minor.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        self.major == 0
    }

    /// The first version a peer of this one refuses: the next minor under 0.x, else the next major.
    #[must_use]
    pub const fn next_break(self) -> Self {
        if self.is_draft() {
            Self::new(0, self.minor + 1, 0)
        } else {
            Self::new(self.major + 1, 0, 0)
        }
    }

    /// The version two peers speak, or `None` when they cannot speak to each other.
    ///
    /// Under 0.x the major and minor must match; from 1.0.0 the major must, and the
    /// lower minor is the one spoken. The patch never decides.
    #[must_use]
    pub fn common(self, other: Self) -> Option<Self> {
        if self.major != other.major {
            return None;
        }
        if self.is_draft() {
            return (self.minor == other.minor).then_some(self.min(other));
        }
        Some(self.min(other))
    }
}

impl fmt::Display for UnijiVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// A string that is not `major.minor.patch` in decimal.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a Uniji protocol version: {0:?}")]
pub struct VersionParseError(String);

impl FromStr for UnijiVersion {
    type Err = VersionParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let refused = || VersionParseError(text.to_owned());
        let mut parts = text.split('.').map(|part| {
            if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(refused());
            }
            part.parse::<u16>().map_err(|_| refused())
        });
        let mut next = || parts.next().ok_or_else(refused)?;
        let version = Self::new(next()?, next()?, next()?);
        match parts.next() {
            None => Ok(version),
            Some(_) => Err(refused()),
        }
    }
}

impl Serialize for UnijiVersion {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for UnijiVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = Cow::<str>::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

impl JsonSchema for UnijiVersion {
    fn schema_name() -> Cow<'static, str> {
        "UnijiVersion".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "A Uniji protocol version, `major.minor.patch`; 0.x is a draft.",
            "type": "string",
            "pattern": r"^\d+\.\d+\.\d+$",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn v(major: u16, minor: u16, patch: u16) -> UnijiVersion {
        UnijiVersion::new(major, minor, patch)
    }

    #[test]
    fn under_0x_only_the_same_minor_is_spoken() {
        assert_eq!(v(0, 1, 0).common(v(0, 1, 3)), Some(v(0, 1, 0)));
        assert_eq!(v(0, 1, 0).common(v(0, 2, 0)), None);
        assert_eq!(v(0, 2, 0).common(v(0, 1, 0)), None);
    }

    #[test]
    fn from_1_0_0_the_lower_minor_of_one_major_is_spoken() {
        assert_eq!(v(1, 3, 0).common(v(1, 1, 2)), Some(v(1, 1, 2)));
        assert_eq!(v(1, 1, 2).common(v(1, 3, 0)), Some(v(1, 1, 2)));
        assert_eq!(v(1, 0, 0).common(v(2, 0, 0)), None);
        assert_eq!(v(0, 1, 0).common(v(1, 1, 0)), None);
    }

    #[test]
    fn the_next_break_is_the_next_minor_under_0x_and_the_next_major_after() {
        assert_eq!(v(0, 1, 3).next_break(), v(0, 2, 0));
        assert_eq!(v(1, 4, 2).next_break(), v(2, 0, 0));
        assert_eq!(v(0, 1, 0).common(v(0, 1, 0).next_break()), None);
    }

    #[test]
    fn reads_and_writes_major_minor_patch() {
        assert_eq!("0.1.0".parse(), Ok(v(0, 1, 0)));
        assert_eq!(v(12, 3, 45).to_string(), "12.3.45");
        assert_eq!(
            serde_json::to_value(v(0, 1, 0)).ok(),
            Some(serde_json::json!("0.1.0"))
        );
    }

    #[test]
    fn refuses_anything_else() {
        for text in [
            "1",
            "0.1",
            "0.1.0.0",
            "0.1.x",
            "v0.1.0",
            "0.1.0-rc1",
            "0..1",
            "+1.0.0",
            "0.1.65536",
        ] {
            assert!(text.parse::<UnijiVersion>().is_err(), "{text}");
        }
        assert!(serde_json::from_value::<UnijiVersion>(serde_json::json!(1)).is_err());
    }
}
