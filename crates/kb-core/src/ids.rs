use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};
use thiserror::Error;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct KillId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum IdError {
    #[error("killmail id must contain only decimal digits")]
    NonDecimal,
    #[error("killmail id must be in 1..=4294967295")]
    OutOfRange,
}

impl FromStr for KillId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
            return Err(IdError::NonDecimal);
        }
        let id = value.parse::<u64>().map_err(|_| IdError::OutOfRange)?;
        if !(1..=u32::MAX as u64).contains(&id) {
            return Err(IdError::OutOfRange);
        }
        Ok(Self(id as u32))
    }
}

impl fmt::Display for KillId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for KillId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(self.0)
    }
}

impl<'de> Deserialize<'de> for KillId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        u32::deserialize(deserializer)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}

impl TryFrom<u32> for KillId {
    type Error = IdError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        if value == 0 {
            Err(IdError::OutOfRange)
        } else {
            Ok(Self(value))
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Hash20(pub [u8; 20]);

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum HashError {
    #[error("killmail hash must be exactly 40 hexadecimal characters")]
    Length,
    #[error("killmail hash contains a non-hexadecimal character")]
    NonHex,
}

impl Hash20 {
    pub fn from_hex(value: &str) -> Result<Self, HashError> {
        if value.len() != 40 {
            return Err(HashError::Length);
        }
        let mut bytes = [0_u8; 20];
        for (idx, pair) in value.as_bytes().chunks_exact(2).enumerate() {
            let high = hex_digit(pair[0]).ok_or(HashError::NonHex)?;
            let low = hex_digit(pair[1]).ok_or(HashError::NonHex)?;
            bytes[idx] = high << 4 | low;
        }
        Ok(Self(bytes))
    }

    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }

    pub const fn zero() -> Self {
        Self([0; 20])
    }
}

const fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

impl FromStr for Hash20 {
    type Err = HashError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_hex(value)
    }
}

impl fmt::Display for Hash20 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Hash20 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Hash20").field(&self.to_hex()).finish()
    }
}

impl Serialize for Hash20 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for Hash20 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::from_hex(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kill_id_parse_table() {
        assert_eq!("1".parse::<KillId>().unwrap().0, 1);
        assert_eq!("00042".parse::<KillId>().unwrap().0, 42);
        assert_eq!("4294967295".parse::<KillId>().unwrap().0, u32::MAX);
        for invalid in [
            "0",
            "4294967296",
            "",
            "-1",
            "+1",
            " 1",
            "1 ",
            "1.0",
            "0x10",
            "１２",
        ] {
            assert!(invalid.parse::<KillId>().is_err(), "{invalid}");
        }
        assert_eq!("abc".parse::<KillId>(), Err(IdError::NonDecimal));
        assert_eq!(
            "999999999999999999999999".parse::<KillId>(),
            Err(IdError::OutOfRange)
        );
    }

    #[test]
    fn hash_parse_table() {
        let upper = "EC54A9012345678901234567890123456789ABCD";
        let hash = Hash20::from_hex(upper).unwrap();
        assert_eq!(hash.to_hex(), upper.to_lowercase());
        assert_eq!(Hash20::from_hex(&hash.to_hex()).unwrap(), hash);
        for invalid in [
            "",
            "00",
            &"0".repeat(39),
            &"0".repeat(41),
            &"g".repeat(40),
            &"é".repeat(20),
        ] {
            assert!(Hash20::from_hex(invalid).is_err(), "{invalid}");
        }
        assert_eq!(Hash20::from_hex(&"0".repeat(39)), Err(HashError::Length));
        assert_eq!(Hash20::from_hex(&"z".repeat(40)), Err(HashError::NonHex));
    }
}
