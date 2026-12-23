//! How vectors travel in JSON: an array of numbers, or one string of
//! base64 holding little-endian `f32`s, four bytes each.
//!
//! The string is far cheaper to read than the array (no float is parsed
//! from text) and a third the size. A field takes either, whichever is
//! sent; what is sent back is the array unless a request asks otherwise.

use std::fmt;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;

/// Why a string is no vector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorError {
    /// Not base64 as the standard alphabet writes it, with its padding.
    NotBase64,
    /// Bytes that are not a whole number of `f32`s.
    PartialValue(usize),
    /// A string with nothing in it.
    Empty,
}

impl fmt::Display for VectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotBase64 => f.write_str(
                "a vector given as a string must be base64 (standard alphabet, with padding)",
            ),
            Self::PartialValue(bytes) => write!(
                f,
                "a vector given as base64 must hold whole 4-byte numbers, not {bytes} bytes"
            ),
            Self::Empty => f.write_str("a vector given as a string may not be empty"),
        }
    }
}

impl std::error::Error for VectorError {}

/// `vector` as base64 of its little-endian bytes.
pub fn encode(vector: &[f32]) -> String {
    let bytes: Vec<u8> = vector
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect();
    STANDARD.encode(bytes)
}

/// The `f32`s in `text`, base64 of their little-endian bytes. Every bit is
/// kept as sent: a negative zero, a subnormal and a NaN come out as they
/// went in (whether a NaN is allowed is for the object's own check, as it
/// is of an array).
pub fn decode(text: &str) -> Result<Vec<f32>, VectorError> {
    if text.is_empty() {
        return Err(VectorError::Empty);
    }
    let bytes = STANDARD.decode(text).map_err(|_| VectorError::NotBase64)?;
    if bytes.len() % 4 != 0 {
        return Err(VectorError::PartialValue(bytes.len()));
    }
    Ok(bytes
        .chunks_exact(4)
        .map(|value| f32::from_le_bytes([value[0], value[1], value[2], value[3]]))
        .collect())
}

/// For `#[serde(with = "vellev_api::wire::vector")]` on an
/// `Option<Vec<f32>>`: reads an array or a base64 string, writes an array.
pub mod vector {
    use std::fmt;

    use serde::de::{self, SeqAccess, Visitor};
    use serde::{Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(
        value: &Option<Vec<f32>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.serialize(serializer)
    }

    /// As many numbers as a sequence says it holds, up to this many, are
    /// made room for before they are read: what serde does for a `Vec`.
    const PRESIZED_AT_MOST: usize = 1 << 16;

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<f32>>, D::Error> {
        deserializer.deserialize_option(Either)
    }

    struct Either;

    impl<'de> Visitor<'de> for Either {
        type Value = Option<Vec<f32>>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array of numbers, or a string of base64")
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_any(Present).map(Some)
        }
    }

    struct Present;

    impl<'de> Visitor<'de> for Present {
        type Value = Vec<f32>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array of numbers, or a string of base64")
        }

        fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
            super::decode(text).map_err(E::custom)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut vector = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(PRESIZED_AT_MOST));
            while let Some(value) = seq.next_element::<f32>()? {
                vector.push(value);
            }
            Ok(vector)
        }
    }
}

/// The schema of a field that takes either form: an array of numbers, or a
/// string of base64 (`format: byte`).
#[cfg(feature = "openapi")]
pub fn vector_schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
    use utoipa::openapi::schema::{
        ArrayBuilder, KnownFormat, ObjectBuilder, OneOfBuilder, SchemaFormat, Type,
    };
    let numbers = ArrayBuilder::new()
        .items(
            ObjectBuilder::new()
                .schema_type(Type::Number)
                .format(Some(SchemaFormat::KnownFormat(KnownFormat::Float))),
        )
        .build();
    let text = ObjectBuilder::new()
        .schema_type(Type::String)
        .format(Some(SchemaFormat::Custom("byte".into())))
        .description(Some(
            "Little-endian f32s, four bytes each, as standard base64 with padding.",
        ))
        .build();
    let null = ObjectBuilder::new().schema_type(Type::Null).build();
    OneOfBuilder::new()
        .item(numbers)
        .item(text)
        .item(null)
        .description(Some("A vector: an array of numbers, or a string of base64 (see the format). Left out or null, none is given."))
        .into()
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "vector")]
        vector: Option<Vec<f32>>,
        #[serde(default)]
        limit: u32,
    }

    /// Values that tell a decoder's mistakes apart: both zeros, subnormals,
    /// the extremes, and odd bit patterns.
    fn awkward() -> Vec<f32> {
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut values = vec![
            0.0,
            -0.0,
            1.0,
            -1.0,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
            f32::from_bits(0x8000_0001),
            f32::MAX,
            f32::MIN,
            f32::EPSILON,
            0.1,
        ];
        for _ in 0..500 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let value = f32::from_bits((state >> 16) as u32);
            if value.is_finite() {
                values.push(value);
            }
        }
        values
    }

    fn bits(vector: &[f32]) -> Vec<u32> {
        vector.iter().map(|value| value.to_bits()).collect()
    }

    #[test]
    fn what_is_encoded_decodes_to_the_same_bits() {
        let vector = awkward();
        let text = encode(&vector);
        assert_eq!(bits(&decode(&text).unwrap()), bits(&vector));
    }

    #[test]
    fn the_bytes_are_little_endian_f32() {
        // 1.0 is 0x3f800000, written 00 00 80 3f.
        assert_eq!(encode(&[1.0]), "AACAPw==");
        assert_eq!(decode("AACAPw==").unwrap(), [1.0]);
        // Not read big-endian, which would be a different number.
        assert_ne!(decode("AACAPw==").unwrap(), [f32::from_bits(0x0000_803f)]);
    }

    #[test]
    fn a_string_and_an_array_of_the_same_numbers_read_as_the_same_vector() {
        let vector = awkward();
        let as_array = serde_json::json!({ "vector": vector, "limit": 3 }).to_string();
        let as_text = serde_json::json!({ "vector": encode(&vector), "limit": 3 }).to_string();
        let (array, text): (Body, Body) = (
            serde_json::from_str(&as_array).unwrap(),
            serde_json::from_str(&as_text).unwrap(),
        );
        // The array went through decimal text, which prints the shortest
        // number that reads back as the same f32: the bits are the same.
        assert_eq!(
            bits(array.vector.as_ref().unwrap()),
            bits(text.vector.as_ref().unwrap())
        );
        assert_eq!((array.limit, text.limit), (3, 3));
    }

    #[test]
    fn what_is_written_is_still_an_array_so_that_nothing_that_reads_it_changes() {
        let body = Body {
            vector: Some(vec![0.5, -2.0]),
            limit: 1,
        };
        assert_eq!(
            serde_json::to_string(&body).unwrap(),
            r#"{"vector":[0.5,-2.0],"limit":1}"#
        );
        let none = Body {
            vector: None,
            limit: 1,
        };
        assert_eq!(serde_json::to_string(&none).unwrap(), r#"{"limit":1}"#);
    }

    #[test]
    fn a_vector_left_out_or_null_is_none() {
        for body in [r#"{"limit":1}"#, r#"{"vector":null,"limit":1}"#] {
            let read: Body = serde_json::from_str(body).unwrap();
            assert_eq!(read.vector, None, "{body}");
        }
    }

    #[test]
    fn a_string_that_is_no_vector_is_refused_and_says_why() {
        let refused = |vector: &str| -> String {
            let body = format!(r#"{{"vector":{vector},"limit":1}}"#);
            serde_json::from_str::<Body>(&body).unwrap_err().to_string()
        };
        assert!(refused(r#""not base64!""#).contains("base64"));
        // Standard alphabet and padding only.
        assert!(refused(r#""AACAPw""#).contains("base64"), "unpadded");
        assert!(refused(r#""AACA-w==""#).contains("base64"), "url alphabet");
        // Three bytes, then five: not whole numbers.
        assert!(refused(r#""AAAA""#).contains("whole 4-byte"));
        assert!(refused(r#""AAAAAAA=""#).contains("whole 4-byte"));
        assert!(refused(r#""""#).contains("empty"));
    }

    #[test]
    fn a_value_of_another_kind_is_refused_and_so_is_base64_inside_an_array() {
        for vector in [r#"1"#, r#"true"#, r#"{}"#, r#"["AACAPw=="]"#, r#"[1, "x"]"#] {
            let body = format!(r#"{{"vector":{vector}}}"#);
            assert!(serde_json::from_str::<Body>(&body).is_err(), "{vector}");
        }
    }

    #[test]
    fn nothing_panics_on_any_text() {
        for text in [
            "",
            "=",
            "====",
            "A",
            "AA",
            "AAA",
            "\u{0}",
            "é",
            "AACAPw==\n",
            " AACAPw==",
        ] {
            let _ = decode(text);
            let body = serde_json::json!({ "vector": text }).to_string();
            let _ = serde_json::from_str::<Body>(&body);
        }
    }

    #[test]
    fn a_nan_or_an_infinity_is_decoded_as_sent_for_the_objects_own_check_to_refuse() {
        let nan = f32::NAN;
        let decoded = decode(&encode(&[nan, f32::INFINITY])).unwrap();
        assert_eq!(bits(&decoded), bits(&[nan, f32::INFINITY]));
    }
}
