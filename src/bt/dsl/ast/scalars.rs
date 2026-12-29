//! Scalar AST primitives: [`DslDuration`] and [`DslKey`].

use alloc::string::{String, ToString as _};
use core::fmt;
use core::str::FromStr;
use core::time::Duration;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Duration literal accepted by time-based DSL nodes (`cooldown`, `delay_async`, `timeout`).
///
/// Deserializes either from a non-negative integer millisecond count (e.g. `250`) or from a unit
/// string supporting `"us"`, `"ms"`, `"s"`, and `"m"` with optional fractional digits (e.g.
/// `"500us"`, `"250ms"`, `"1.5s"`, `"2m"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DslDuration(Duration);

impl DslDuration {
    /// Wraps a [`Duration`].
    #[inline]
    #[must_use]
    pub const fn from_duration(duration: Duration) -> Self {
        Self(duration)
    }

    /// Constructs a [`DslDuration`] from whole milliseconds.
    #[inline]
    #[must_use]
    pub const fn from_millis(ms: u64) -> Self {
        Self(Duration::from_millis(ms))
    }

    /// Returns the underlying [`Duration`].
    #[inline]
    #[must_use]
    pub const fn as_duration(self) -> Duration {
        self.0
    }

    /// Parses a unit-suffixed duration string (`"us"`, `"ms"`, `"s"`, `"m"`).
    ///
    /// # Errors
    ///
    /// Returns a static error description if the string is negative, empty, malformed, overflows
    /// [`Duration`], or uses an unsupported unit.
    pub fn parse_str(input: &str) -> Result<Self, &'static str> {
        let s = input.trim();
        if s.is_empty() {
            return Err("duration string must not be empty");
        }
        if s.starts_with('-') {
            return Err("duration must be non-negative");
        }

        let (num_str, unit_ns): (&str, u128) = if let Some(n) = s.strip_suffix("ms") {
            (n, 1_000_000)
        } else if let Some(n) = s.strip_suffix("us") {
            (n, 1_000)
        } else if let Some(n) = s.strip_suffix('s') {
            (n, 1_000_000_000)
        } else if let Some(n) = s.strip_suffix('m') {
            (n, 60_000_000_000)
        } else {
            return Err("duration string must end with one of `us`, `ms`, `s`, or `m`");
        };

        let (int_str, frac_str) = match num_str.split_once('.') {
            Some((i, f)) => (i, Some(f)),
            None => (num_str, None),
        };

        if int_str.is_empty() || !int_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err("duration integer part must contain only ASCII digits");
        }

        let int_val: u128 = int_str.parse().map_err(|_| "duration integer overflow")?;
        let base_ns = int_val
            .checked_mul(unit_ns)
            .ok_or("duration overflowed nanoseconds")?;

        let frac_ns = if let Some(frac) = frac_str {
            if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err("duration fractional part must contain only ASCII digits");
            }
            if frac.len() > 12 {
                return Err("duration fractional precision exceeds 12 digits");
            }
            let frac_val: u128 = frac.parse().map_err(|_| "duration fractional overflow")?;
            let denom = 10_u128
                .checked_pow(u32::try_from(frac.len()).map_err(|_| "duration precision overflow")?)
                .ok_or("duration denominator overflow")?;
            frac_val
                .checked_mul(unit_ns)
                .ok_or("duration fractional overflow")?
                / denom
        } else {
            0
        };

        let total_ns = base_ns
            .checked_add(frac_ns)
            .ok_or("duration total nanoseconds overflow")?;
        let secs =
            u64::try_from(total_ns / 1_000_000_000).map_err(|_| "duration seconds overflow")?;
        let nanos =
            u32::try_from(total_ns % 1_000_000_000).map_err(|_| "duration nanoseconds overflow")?;
        Ok(Self(Duration::new(secs, nanos)))
    }
}

impl FromStr for DslDuration {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_str(s)
    }
}

impl From<Duration> for DslDuration {
    #[inline]
    fn from(duration: Duration) -> Self {
        Self(duration)
    }
}

impl From<DslDuration> for Duration {
    #[inline]
    fn from(duration: DslDuration) -> Self {
        duration.0
    }
}

impl fmt::Display for DslDuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = self.0.as_secs();
        let nanos = self.0.subsec_nanos();
        if secs == 0 && nanos == 0 {
            return f.write_str("0ms");
        }
        if nanos == 0 {
            if secs.is_multiple_of(60) {
                return write!(f, "{}m", secs / 60);
            }
            return write!(f, "{secs}s");
        }
        if nanos.is_multiple_of(1_000_000) {
            return write!(f, "{}ms", self.0.as_millis());
        }
        if nanos.is_multiple_of(1_000) {
            return write!(f, "{}us", self.0.as_micros());
        }
        write!(f, "{}.{:03}us", self.0.as_micros(), nanos % 1_000)
    }
}

impl Serialize for DslDuration {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for DslDuration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DurationVisitor;

        impl Visitor<'_> for DurationVisitor {
            type Value = DslDuration;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(
                    "a non-negative millisecond integer or duration string (`us`, `ms`, `s`, `m`)",
                )
            }

            fn visit_u64<E: de::Error>(self, ms: u64) -> Result<Self::Value, E> {
                Ok(DslDuration::from_duration(Duration::from_millis(ms)))
            }

            fn visit_i64<E: de::Error>(self, ms: i64) -> Result<Self::Value, E> {
                if ms < 0 {
                    return Err(E::custom("duration must be non-negative"));
                }
                Ok(DslDuration::from_duration(Duration::from_millis(
                    ms.cast_unsigned(),
                )))
            }

            fn visit_str<E: de::Error>(self, s: &str) -> Result<Self::Value, E> {
                DslDuration::parse_str(s).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(DurationVisitor)
    }
}

/// Discrete key used to route `switch` branches.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DslKey {
    /// UTF-8 string key.
    String(String),
    /// Signed 64-bit integer key.
    I64(i64),
    /// Boolean key.
    Bool(bool),
}

impl From<String> for DslKey {
    #[inline]
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for DslKey {
    #[inline]
    fn from(value: &str) -> Self {
        Self::String(value.to_string())
    }
}

impl From<i64> for DslKey {
    #[inline]
    fn from(value: i64) -> Self {
        Self::I64(value)
    }
}

impl From<i32> for DslKey {
    #[inline]
    fn from(value: i32) -> Self {
        Self::I64(i64::from(value))
    }
}

impl From<bool> for DslKey {
    #[inline]
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl fmt::Display for DslKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::String(s) => f.write_str(s),
            Self::I64(n) => write!(f, "{n}"),
            Self::Bool(b) => write!(f, "{b}"),
        }
    }
}

impl Serialize for DslKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::String(s) => serializer.serialize_str(s),
            Self::I64(n) => serializer.serialize_i64(*n),
            Self::Bool(b) => serializer.serialize_bool(*b),
        }
    }
}

impl<'de> Deserialize<'de> for DslKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;

        impl Visitor<'_> for KeyVisitor {
            type Value = DslKey;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, integer, or boolean switch key")
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(DslKey::Bool(v))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(DslKey::I64(v))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                i64::try_from(v)
                    .map(DslKey::I64)
                    .map_err(|_| E::custom("integer switch key exceeds i64::MAX"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(DslKey::String(v.to_string()))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(DslKey::String(v))
            }
        }

        deserializer.deserialize_any(KeyVisitor)
    }
}
