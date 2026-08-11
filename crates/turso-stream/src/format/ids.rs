use std::{fmt, str::FromStr};

use serde::{de::Error as _, Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use super::{FormatError, Result};

const MAX_DATABASE_ID_BYTES: usize = 128;
const MAX_OBJECT_KEY_BYTES: usize = 1024;

fn encode_lower_hex(bytes: &[u8], output: &mut [u8]) {
    hex::encode_to_slice(bytes, output).expect("hex output has exactly twice the input length");
}

/// A path-safe database identity supplied by the host.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(String);

impl DatabaseId {
    /// Parses a canonical database identity.
    pub fn parse(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= MAX_DATABASE_ID_BYTES
            && value
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphanumeric())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
        if !valid {
            return Err(FormatError::InvalidIdentifier { kind: "database" });
        }
        Ok(Self(value))
    }

    /// Returns the canonical identity text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DatabaseId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for DatabaseId {
    type Err = FormatError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl Serialize for DatabaseId {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for DatabaseId {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

/// A 128-bit database generation encoded as 32 lowercase hexadecimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation([u8; 16]);

impl Generation {
    /// Creates a nonzero generation from its binary representation.
    pub fn from_bytes(bytes: [u8; 16]) -> Result<Self> {
        if bytes == [0; 16] {
            return Err(FormatError::InvalidIdentifier { kind: "generation" });
        }
        Ok(Self(bytes))
    }

    /// Parses the canonical lowercase hexadecimal representation.
    pub fn parse(value: &str) -> Result<Self> {
        if value.len() != 32
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(FormatError::InvalidIdentifier { kind: "generation" });
        }
        let mut bytes = [0; 16];
        hex::decode_to_slice(value, &mut bytes)
            .map_err(|_| FormatError::InvalidIdentifier { kind: "generation" })?;
        Self::from_bytes(bytes)
    }

    /// Returns the binary generation.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut encoded = [0; 32];
        encode_lower_hex(&self.0, &mut encoded);
        formatter.write_str(std::str::from_utf8(&encoded).expect("lowercase hex is UTF-8"))
    }
}

impl FromStr for Generation {
    type Err = FormatError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl Serialize for Generation {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut encoded = [0; 32];
        encode_lower_hex(&self.0, &mut encoded);
        serializer.serialize_str(std::str::from_utf8(&encoded).expect("lowercase hex is UTF-8"))
    }
}

impl<'de> Deserialize<'de> for Generation {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(&String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

macro_rules! counter_type {
    ($name:ident, $label:literal) => {
        #[doc = concat!("A monotonically increasing ", $label, ".")]
        #[derive(
            Debug,
            Clone,
            Copy,
            Default,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Serialize,
            Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(u64);

        impl $name {
            /// The zero value.
            pub const ZERO: Self = Self(0);
            /// The largest representable value.
            pub const MAX: Self = Self(u64::MAX);

            /// Creates a value from its integer representation.
            pub const fn new(value: u64) -> Self {
                Self(value)
            }

            /// Returns the integer representation.
            pub const fn get(self) -> u64 {
                self.0
            }

            /// Returns the next value or a typed overflow error.
            pub fn checked_next(self) -> Result<Self> {
                self.0
                    .checked_add(1)
                    .map(Self)
                    .ok_or(FormatError::CounterOverflow { counter: $label })
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(formatter)
            }
        }
    };
}

counter_type!(Revision, "revision");
counter_type!(CommitSeq, "commit sequence");

/// A SHA-256 digest encoded as 64 lowercase hexadecimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Sha256Hash([u8; 32]);

impl Sha256Hash {
    /// Hashes a byte slice.
    pub fn digest(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }

    /// Creates a hash from raw bytes.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Parses the canonical lowercase hexadecimal representation.
    pub fn parse(value: &str) -> Result<Self> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(FormatError::InvalidSha256);
        }
        let mut bytes = [0; 32];
        hex::decode_to_slice(value, &mut bytes).map_err(|_| FormatError::InvalidSha256)?;
        Ok(Self(bytes))
    }

    /// Returns the raw digest.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for Sha256Hash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut encoded = [0; 64];
        encode_lower_hex(&self.0, &mut encoded);
        formatter.write_str(std::str::from_utf8(&encoded).expect("lowercase hex is UTF-8"))
    }
}

impl FromStr for Sha256Hash {
    type Err = FormatError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl Serialize for Sha256Hash {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut encoded = [0; 64];
        encode_lower_hex(&self.0, &mut encoded);
        serializer.serialize_str(std::str::from_utf8(&encoded).expect("lowercase hex is UTF-8"))
    }
}

impl<'de> Deserialize<'de> for Sha256Hash {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(&String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

/// A validated, relative object-store key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// Parses a canonical protocol key.
    pub fn parse(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= MAX_OBJECT_KEY_BYTES
            && value.is_ascii()
            && !value.starts_with('/')
            && !value.ends_with('/')
            && !value.contains("//")
            && !value.contains('\\')
            && value.split('/').all(|segment| {
                !matches!(segment, "" | "." | "..")
                    && segment.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
            });
        if !valid {
            return Err(FormatError::InvalidObjectKey {
                reason: "key must be a relative ASCII path with canonical segments",
            });
        }
        Ok(Self(value))
    }

    /// Returns the key text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the mutable HEAD key for a database.
    pub fn head(database_id: &DatabaseId) -> Self {
        Self::generated(format!("databases/{database_id}/HEAD"))
    }

    /// Returns a content-addressed manifest key.
    pub fn manifest(
        database_id: &DatabaseId,
        generation: Generation,
        revision: Revision,
        sha256: Sha256Hash,
    ) -> Self {
        Self::generated(format!(
            "databases/{database_id}/manifests/{generation}/{revision}-{sha256}.json"
        ))
    }

    /// Returns a content-addressed pack key.
    pub fn pack(database_id: &DatabaseId, sha256: Sha256Hash) -> Self {
        let encoded = sha256.to_string();
        Self::generated(format!(
            "databases/{database_id}/packs/{}/{encoded}.tsp",
            &encoded[..2]
        ))
    }

    fn generated(value: String) -> Self {
        debug_assert!(Self::parse(value.clone()).is_ok());
        Self(value)
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for ObjectKey {
    type Err = FormatError;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl Serialize for ObjectKey {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}
