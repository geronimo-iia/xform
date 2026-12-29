//! `serde::Deserializer` implementation for `&ParamValue` with path-preserving error propagation.

use alloc::collections::btree_map;
use alloc::string::String;
use core::slice;

use serde::Deserializer;
use serde::de::{
    self, DeserializeSeed, EnumAccess, IntoDeserializer as _, MapAccess, SeqAccess, Unexpected,
    VariantAccess, Visitor,
};

use super::{ParamError, ParamValue};

impl<'de> Deserializer<'de> for &'de ParamValue {
    type Error = ParamError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self {
            ParamValue::Null => visitor.visit_unit(),
            ParamValue::Bool(b) => visitor.visit_bool(*b),
            ParamValue::I64(n) => visitor.visit_i64(*n),
            ParamValue::U64(n) => visitor.visit_u64(*n),
            ParamValue::F64(n) => visitor.visit_f64(*n),
            ParamValue::String(s) => visitor.visit_borrowed_str(s),
            ParamValue::Seq(items) => visitor.visit_seq(SeqDeserializer {
                iter: items.iter(),
                index: 0,
            }),
            ParamValue::Map(entries) => visitor.visit_map(MapDeserializer {
                iter: entries.iter(),
                current: None,
            }),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self {
            ParamValue::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self {
            ParamValue::Null => visitor.visit_unit(),
            ParamValue::Map(m) if m.is_empty() => visitor.visit_unit(),
            _ => self.deserialize_any(visitor),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self {
            ParamValue::Null => visitor.visit_map(EmptyMapDeserializer),
            _ => self.deserialize_any(visitor),
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self {
            ParamValue::String(s) => visitor.visit_enum(UnitEnumDeserializer(s)),
            ParamValue::Map(m) if m.len() == 1 => {
                let (key, value) = m.iter().next().expect("checked len == 1");
                visitor.visit_enum(MapEnumDeserializer { key, value })
            }
            ParamValue::Map(m) => Err(de::Error::invalid_length(
                m.len(),
                &"map with exactly 1 entry for enum variant",
            )),
            _ => Err(de::Error::invalid_type(
                self.unexpected(),
                &"string or single-entry map for enum",
            )),
        }
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf seq tuple tuple_struct map identifier ignored_any
    }
}

struct SeqDeserializer<'de> {
    iter: slice::Iter<'de, ParamValue>,
    index: usize,
}

impl<'de> SeqAccess<'de> for SeqDeserializer<'de> {
    type Error = ParamError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        let Some(val) = self.iter.next() else {
            return Ok(None);
        };
        let idx = self.index;
        self.index += 1;
        seed.deserialize(val)
            .map(Some)
            .map_err(|err| err.prepend_index(idx))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.iter.len())
    }
}

struct MapDeserializer<'de> {
    iter: btree_map::Iter<'de, String, ParamValue>,
    current: Option<(&'de str, &'de ParamValue)>,
}

impl<'de> MapAccess<'de> for MapDeserializer<'de> {
    type Error = ParamError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        let Some((k, v)) = self.iter.next() else {
            return Ok(None);
        };
        self.current = Some((k.as_str(), v));
        seed.deserialize(k.as_str().into_deserializer()).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        let (key, val) = self
            .current
            .take()
            .expect("next_value_seed called before next_key_seed");
        seed.deserialize(val).map_err(|err| err.prepend_field(key))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.iter.len())
    }
}

struct EmptyMapDeserializer;

impl<'de> MapAccess<'de> for EmptyMapDeserializer {
    type Error = ParamError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        _seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        Ok(None)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        _seed: V,
    ) -> Result<V::Value, Self::Error> {
        unreachable!("EmptyMapDeserializer never yields a key")
    }

    fn size_hint(&self) -> Option<usize> {
        Some(0)
    }
}

struct UnitEnumDeserializer<'de>(&'de str);

impl<'de> EnumAccess<'de> for UnitEnumDeserializer<'de> {
    type Error = ParamError;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let val = seed.deserialize(self.0.into_deserializer())?;
        Ok((val, self))
    }
}

impl<'de> VariantAccess<'de> for UnitEnumDeserializer<'de> {
    type Error = ParamError;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        _seed: T,
    ) -> Result<T::Value, Self::Error> {
        Err(de::Error::invalid_type(
            Unexpected::UnitVariant,
            &"newtype variant",
        ))
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, Self::Error> {
        Err(de::Error::invalid_type(
            Unexpected::UnitVariant,
            &"tuple variant",
        ))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Self::Error> {
        Err(de::Error::invalid_type(
            Unexpected::UnitVariant,
            &"struct variant",
        ))
    }
}

struct MapEnumDeserializer<'de> {
    key: &'de str,
    value: &'de ParamValue,
}

impl<'de> EnumAccess<'de> for MapEnumDeserializer<'de> {
    type Error = ParamError;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Self::Error> {
        let val = seed.deserialize(self.key.into_deserializer())?;
        Ok((val, self))
    }
}

impl<'de> VariantAccess<'de> for MapEnumDeserializer<'de> {
    type Error = ParamError;

    fn unit_variant(self) -> Result<(), Self::Error> {
        match self.value {
            ParamValue::Null => Ok(()),
            other => Err(de::Error::invalid_type(
                other.unexpected(),
                &"null for unit variant",
            ))
            .map_err(|err: ParamError| err.prepend_field(self.key)),
        }
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        seed.deserialize(self.value)
            .map_err(|err| err.prepend_field(self.key))
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.value
            .deserialize_seq(visitor)
            .map_err(|err| err.prepend_field(self.key))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.value
            .deserialize_struct("", fields, visitor)
            .map_err(|err| err.prepend_field(self.key))
    }
}
