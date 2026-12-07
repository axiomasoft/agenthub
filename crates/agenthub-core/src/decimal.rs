//! Bounded fixed-point decimal representation (up to 7 fractional digits, zero binary floats).

use std::{fmt, str::FromStr};

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::errors::DomainError;

pub const MAX_INTEGER_DIGITS: usize = 15;
pub const MAX_FRACTIONAL_DIGITS: u32 = 7;

/// Arbitrary-precision decimal capped at 15 integer digits and 1..=7 fractional digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BoundedDecimal(Decimal);

impl BoundedDecimal {
    /// Parse a canonical decimal string matching `^-?[0-9]{1,15}(\.[0-9]{1,7})?$`.
    pub fn parse(raw: &str) -> Result<Self, DomainError> {
        validate_decimal_str(raw)?;
        let decimal = Decimal::from_str(raw)
            .map_err(|_| DomainError::InvalidRequest("invalid bounded decimal".into()))?;
        Ok(Self(decimal))
    }

    /// Construct from a `rust_decimal::Decimal` checking scale and integer digit bounds.
    pub fn from_decimal(value: Decimal) -> Result<Self, DomainError> {
        let formatted = value.to_string();
        Self::parse(&formatted)
    }

    pub fn as_decimal(self) -> Decimal {
        self.0
    }
}

fn validate_decimal_str(raw: &str) -> Result<(), DomainError> {
    if raw.is_empty() || raw.contains(['e', 'E', '+', ' ']) {
        return Err(DomainError::InvalidRequest(
            "bounded decimal forbids whitespace, floats, and exponents".into(),
        ));
    }
    let unsigned = raw.strip_prefix('-').unwrap_or(raw);
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((int_part, frac_part)) => (int_part, Some(frac_part)),
        None => (unsigned, None),
    };
    if int_part.is_empty()
        || int_part.len() > MAX_INTEGER_DIGITS
        || !int_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(DomainError::InvalidRequest(
            "bounded decimal integer part must be 1..=15 ASCII digits".into(),
        ));
    }
    if let Some(frac) = frac_part
        && (frac.is_empty()
            || frac.len() > MAX_FRACTIONAL_DIGITS as usize
            || !frac.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(DomainError::InvalidRequest(
            "bounded decimal fractional part must be 1..=7 ASCII digits".into(),
        ));
    }
    Ok(())
}

impl fmt::Display for BoundedDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for BoundedDecimal {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for BoundedDecimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for BoundedDecimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_up_to_seven_fractional_digits_and_rejects_eight_or_floats() {
        for valid in [
            "0",
            "-15",
            "123456789012345.1234567",
            "0.0000001",
            "-0.1234567",
        ] {
            let Ok(parsed) = BoundedDecimal::parse(valid) else {
                panic!("expected valid bounded decimal for {valid}");
            };
            let Ok(reparsed) = BoundedDecimal::parse(&parsed.to_string()) else {
                panic!("expected valid round-trip decimal for {parsed}");
            };
            assert_eq!(reparsed, parsed);
        }
        for invalid in [
            "",
            ".5",
            "1.",
            "1.12345678",
            "1234567890123456",
            "1e-5",
            "+1.5",
            "NaN",
            " 1.0",
        ] {
            assert!(
                BoundedDecimal::parse(invalid).is_err(),
                "must reject {invalid}"
            );
        }
        assert!(BoundedDecimal::from_decimal(Decimal::new(1234567, 7)).is_ok());
        assert!(BoundedDecimal::from_decimal(Decimal::new(12345678, 8)).is_err());
    }
}
