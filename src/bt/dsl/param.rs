//! `#![no_std]` + `alloc` dynamic parameter value and typed deserialization error.

mod de;

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString as _};
use alloc::vec::Vec;
use core::fmt;

use serde::de::{self as serde_de, DeserializeOwned, MapAccess, SeqAccess, Unexpected, Visitor};
use serde::ser::{SerializeMap as _, SerializeSeq as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Error returned by [`ParamValue::deserialize_into`], including nested field/index path context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamError {
    path: String,
    message: String,
}

impl ParamError {
    /// Returns the dot/bracket field path where deserialization failed, or `""` at the root.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the underlying `serde` error message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    pub(super) fn prepend_field(mut self, key: &str) -> Self {
        if self.path.is_empty() {
            self.path = key.to_string();
        } else if self.path.starts_with('[') {
            self.path = format!("{key}{}", self.path);
        } else {
            self.path = format!("{key}.{}", self.path);
        }
        self
    }

    pub(super) fn prepend_index(mut self, idx: usize) -> Self {
        if self.path.is_empty() {
            self.path = format!("[{idx}]");
        } else if self.path.starts_with('[') {
            self.path = format!("[{idx}]{}", self.path);
        } else {
            self.path = format!("[{idx}].{}", self.path);
        }
        self
    }
}

impl fmt::Display for ParamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path.is_empty() {
            f.write_str(&self.message)
        } else {
            write!(f, "at `{}`: {}", self.path, self.message)
        }
    }
}

impl core::error::Error for ParamError {}

impl serde_de::Error for ParamError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self {
            path: String::new(),
            message: msg.to_string(),
        }
    }
}

/// Format-agnostic dynamic parameter payload stored in `with` blocks of
/// [`BtNodeSpec`](crate::bt::dsl::BtNodeSpec).
///
/// Deserializes from JSON, YAML, or any other `serde` format and deserializes directly into
/// concrete Rust structs/enums via [`ParamValue::deserialize_into`] under `#![no_std]` + `alloc`.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum ParamValue {
    /// Null / unit value.
    #[default]
    Null,
    /// Boolean value.
    Bool(bool),
    /// Negative signed 64-bit integer (or explicitly constructed `i64`).
    I64(i64),
    /// Non-negative unsigned 64-bit integer.
    U64(u64),
    /// 64-bit floating-point number.
    F64(f64),
    /// Owned UTF-8 string.
    String(String),
    /// Ordered sequence of parameter values.
    Seq(Vec<Self>),
    /// String-keyed map of parameter values.
    Map(BTreeMap<String, Self>),
}

impl ParamValue {
    /// Deserializes this parameter payload into a strongly typed Rust configuration value `P`.
    ///
    /// Nested field and sequence-index paths are preserved on [`ParamError::path`].
    ///
    /// # Errors
    ///
    /// Returns [`ParamError`] if the payload shape, field names, or scalar types do not match `P`.
    pub fn deserialize_into<P: DeserializeOwned>(&self) -> Result<P, ParamError> {
        P::deserialize(self)
    }

    pub(super) fn unexpected(&self) -> Unexpected<'_> {
        match self {
            Self::Null => Unexpected::Unit,
            Self::Bool(b) => Unexpected::Bool(*b),
            Self::I64(n) => Unexpected::Signed(*n),
            Self::U64(n) => Unexpected::Unsigned(*n),
            Self::F64(n) => Unexpected::Float(*n),
            Self::String(s) => Unexpected::Str(s),
            Self::Seq(_) => Unexpected::Seq,
            Self::Map(_) => Unexpected::Map,
        }
    }
}

impl Serialize for ParamValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Bool(b) => serializer.serialize_bool(*b),
            Self::I64(n) => serializer.serialize_i64(*n),
            Self::U64(n) => serializer.serialize_u64(*n),
            Self::F64(n) => serializer.serialize_f64(*n),
            Self::String(s) => serializer.serialize_str(s),
            Self::Seq(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            Self::Map(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    map.serialize_entry(k, v)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ParamValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ParamValueVisitor;

        impl<'de> Visitor<'de> for ParamValueVisitor {
            type Value = ParamValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any valid parameter value")
            }

            fn visit_bool<E: serde_de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(ParamValue::Bool(v))
            }

            fn visit_i64<E: serde_de::Error>(self, v: i64) -> Result<Self::Value, E> {
                // Normalize non-negative integers to U64 for cross-format (JSON/YAML) equality.
                if v < 0 {
                    Ok(ParamValue::I64(v))
                } else {
                    Ok(ParamValue::U64(v.cast_unsigned()))
                }
            }

            fn visit_u64<E: serde_de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(ParamValue::U64(v))
            }

            fn visit_f64<E: serde_de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(ParamValue::F64(v))
            }

            fn visit_str<E: serde_de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(ParamValue::String(v.to_string()))
            }

            fn visit_string<E: serde_de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(ParamValue::String(v))
            }

            fn visit_none<E: serde_de::Error>(self) -> Result<Self::Value, E> {
                Ok(ParamValue::Null)
            }

            fn visit_unit<E: serde_de::Error>(self) -> Result<Self::Value, E> {
                Ok(ParamValue::Null)
            }

            fn visit_some<D: Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Self::Value, D::Error> {
                deserializer.deserialize_any(self)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(elem) = seq.next_element()? {
                    out.push(elem);
                }
                Ok(ParamValue::Seq(out))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((k, v)) = map.next_entry()? {
                    out.insert(k, v);
                }
                Ok(ParamValue::Map(out))
            }
        }

        deserializer.deserialize_any(ParamValueVisitor)
    }
}
