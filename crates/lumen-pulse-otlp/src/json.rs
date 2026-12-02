//! OTLP/JSON field codecs: hex IDs, lenient 64-bit integers, enum integers, and base64 bytes.

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serializer};

use crate::proto::{AnyValue, ArrayValue, KeyValueList, any_value};

/// A JSON scalar that may carry a number either natively or as a string.
#[derive(Deserialize)]
#[serde(untagged)]
enum Scalar {
    Unsigned(u64),
    Signed(i64),
    Float(f64),
    Text(String),
}

pub fn string_or_null<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(d)?.unwrap_or_default())
}

pub fn vec_or_null<'de, D, T>(d: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(d)?.unwrap_or_default())
}

/// `fixed64` / `uint64` fields: proto3 JSON allows both `123` and `"123"`.
pub fn u64_lenient<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    match Option::<Scalar>::deserialize(d)? {
        None => Ok(0),
        Some(Scalar::Unsigned(v)) => Ok(v),
        Some(Scalar::Signed(v)) => {
            u64::try_from(v).map_err(|_| D::Error::custom(format!("negative uint64 `{v}`")))
        }
        Some(Scalar::Float(v)) => Err(D::Error::custom(format!("non-integer uint64 `{v}`"))),
        Some(Scalar::Text(s)) => s
            .trim()
            .parse::<u64>()
            .map_err(|_| D::Error::custom(format!("invalid uint64 string `{s}`"))),
    }
}

/// `int64` fields: proto3 JSON allows both `-5` and `"-5"`.
pub fn i64_lenient<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    match Option::<Scalar>::deserialize(d)? {
        None => Ok(None),
        Some(Scalar::Signed(v)) => Ok(Some(v)),
        Some(Scalar::Unsigned(v)) => i64::try_from(v)
            .map(Some)
            .map_err(|_| D::Error::custom(format!("int64 out of range `{v}`"))),
        Some(Scalar::Float(v)) => Err(D::Error::custom(format!("non-integer int64 `{v}`"))),
        Some(Scalar::Text(s)) => s
            .trim()
            .parse::<i64>()
            .map(Some)
            .map_err(|_| D::Error::custom(format!("invalid int64 string `{s}`"))),
    }
}

/// `double` fields: numbers, numeric strings, and the proto3 JSON `"NaN"` / `"Infinity"` forms.
pub fn f64_lenient<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
    match Option::<Scalar>::deserialize(d)? {
        None => Ok(None),
        Some(Scalar::Unsigned(v)) => Ok(Some(v as f64)),
        Some(Scalar::Signed(v)) => Ok(Some(v as f64)),
        Some(Scalar::Float(v)) => Ok(Some(v)),
        Some(Scalar::Text(s)) => match s.as_str() {
            "NaN" => Ok(Some(f64::NAN)),
            "Infinity" => Ok(Some(f64::INFINITY)),
            "-Infinity" => Ok(Some(f64::NEG_INFINITY)),
            other => other
                .trim()
                .parse::<f64>()
                .map(Some)
                .map_err(|_| D::Error::custom(format!("invalid double string `{s}`"))),
        },
    }
}

/// OTLP/JSON trace and span IDs are case-insensitive hex strings (not base64).
pub fn hex_bytes<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
    let Some(text) = Option::<String>::deserialize(d)? else {
        return Ok(Vec::new());
    };
    decode_hex(&text).ok_or_else(|| D::Error::custom(format!("invalid hex id `{text}`")))
}

fn decode_hex(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    let (pairs, rest) = bytes.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|[hi, lo]| Some((hex_nibble(*hi)? << 4) | hex_nibble(*lo)?))
        .collect()
}

const fn hex_nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

fn enum_value<'de, D: Deserializer<'de>>(
    d: D,
    names: &[(&str, i32)],
    what: &str,
) -> Result<i32, D::Error> {
    match Option::<Scalar>::deserialize(d)? {
        None => Ok(0),
        Some(Scalar::Unsigned(v)) => {
            i32::try_from(v).map_err(|_| D::Error::custom(format!("{what} out of range `{v}`")))
        }
        Some(Scalar::Signed(v)) => {
            i32::try_from(v).map_err(|_| D::Error::custom(format!("{what} out of range `{v}`")))
        }
        Some(Scalar::Float(v)) => Err(D::Error::custom(format!("invalid {what} `{v}`"))),
        Some(Scalar::Text(s)) => names
            .iter()
            .find(|(name, _)| *name == s)
            .map(|(_, v)| *v)
            .ok_or_else(|| D::Error::custom(format!("unknown {what} `{s}`"))),
    }
}

pub fn span_kind<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
    enum_value(
        d,
        &[
            ("SPAN_KIND_UNSPECIFIED", 0),
            ("SPAN_KIND_INTERNAL", 1),
            ("SPAN_KIND_SERVER", 2),
            ("SPAN_KIND_CLIENT", 3),
            ("SPAN_KIND_PRODUCER", 4),
            ("SPAN_KIND_CONSUMER", 5),
        ],
        "span kind",
    )
}

pub fn status_code<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
    enum_value(
        d,
        &[
            ("STATUS_CODE_UNSET", 0),
            ("STATUS_CODE_OK", 1),
            ("STATUS_CODE_ERROR", 2),
        ],
        "status code",
    )
}

pub fn severity_number<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
    const NAMES: [(&str, i32); 25] = [
        ("SEVERITY_NUMBER_UNSPECIFIED", 0),
        ("SEVERITY_NUMBER_TRACE", 1),
        ("SEVERITY_NUMBER_TRACE2", 2),
        ("SEVERITY_NUMBER_TRACE3", 3),
        ("SEVERITY_NUMBER_TRACE4", 4),
        ("SEVERITY_NUMBER_DEBUG", 5),
        ("SEVERITY_NUMBER_DEBUG2", 6),
        ("SEVERITY_NUMBER_DEBUG3", 7),
        ("SEVERITY_NUMBER_DEBUG4", 8),
        ("SEVERITY_NUMBER_INFO", 9),
        ("SEVERITY_NUMBER_INFO2", 10),
        ("SEVERITY_NUMBER_INFO3", 11),
        ("SEVERITY_NUMBER_INFO4", 12),
        ("SEVERITY_NUMBER_WARN", 13),
        ("SEVERITY_NUMBER_WARN2", 14),
        ("SEVERITY_NUMBER_WARN3", 15),
        ("SEVERITY_NUMBER_WARN4", 16),
        ("SEVERITY_NUMBER_ERROR", 17),
        ("SEVERITY_NUMBER_ERROR2", 18),
        ("SEVERITY_NUMBER_ERROR3", 19),
        ("SEVERITY_NUMBER_ERROR4", 20),
        ("SEVERITY_NUMBER_FATAL", 21),
        ("SEVERITY_NUMBER_FATAL2", 22),
        ("SEVERITY_NUMBER_FATAL3", 23),
        ("SEVERITY_NUMBER_FATAL4", 24),
    ];
    enum_value(d, &NAMES, "severity number")
}

#[allow(clippy::trivially_copy_pass_by_ref)] // serde's `serialize_with` signature.
pub fn i64_as_string<S: Serializer>(v: &i64, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&v.to_string())
}

/// JSON shape of `AnyValue`: an object with at most one of the `*Value` keys.
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
#[allow(clippy::struct_field_names)] // Field names mirror the OTLP/JSON keys.
pub struct AnyValueJson {
    #[serde(alias = "string_value")]
    string_value: Option<String>,
    #[serde(alias = "bool_value")]
    bool_value: Option<bool>,
    #[serde(alias = "int_value", deserialize_with = "i64_lenient")]
    int_value: Option<i64>,
    #[serde(alias = "double_value", deserialize_with = "f64_lenient")]
    double_value: Option<f64>,
    #[serde(alias = "array_value")]
    array_value: Option<ArrayValue>,
    #[serde(alias = "kvlist_value")]
    kvlist_value: Option<KeyValueList>,
    #[serde(alias = "bytes_value")]
    bytes_value: Option<String>,
}

impl TryFrom<AnyValueJson> for AnyValue {
    type Error = String;

    fn try_from(json: AnyValueJson) -> Result<Self, Self::Error> {
        use any_value::Value;
        let value = if let Some(v) = json.string_value {
            Some(Value::StringValue(v))
        } else if let Some(v) = json.bool_value {
            Some(Value::BoolValue(v))
        } else if let Some(v) = json.int_value {
            Some(Value::IntValue(v))
        } else if let Some(v) = json.double_value {
            Some(Value::DoubleValue(v))
        } else if let Some(v) = json.array_value {
            Some(Value::ArrayValue(v))
        } else if let Some(v) = json.kvlist_value {
            Some(Value::KvlistValue(v))
        } else if let Some(v) = json.bytes_value {
            Some(Value::BytesValue(
                base64_decode(&v).ok_or_else(|| format!("invalid base64 bytesValue `{v}`"))?,
            ))
        } else {
            None
        };
        Ok(Self { value })
    }
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding (how proto3 JSON renders `bytes`).
pub fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(BASE64[((n >> (18 - 6 * i)) & 0x3f) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Decodes standard or URL-safe base64, with or without padding.
pub fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let trimmed = text.trim_end_matches('=');
    let mut out = Vec::with_capacity(trimmed.len() * 3 / 4);
    let mut acc = 0_u32;
    let mut bits = 0_u32;
    for c in trimmed.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        acc = (acc << 6) | u32::from(v);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    // A single dangling sextet cannot encode a whole byte.
    if bits >= 6 {
        return None;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trip_and_rejects_garbage() {
        assert_eq!(decode_hex("00ffAB"), Some(vec![0x00, 0xff, 0xab]));
        assert_eq!(decode_hex(""), Some(Vec::new()));
        assert_eq!(decode_hex("abc"), None);
        assert_eq!(decode_hex("zz"), None);
    }

    #[test]
    fn base64_matches_rfc4648_vectors() {
        for (raw, encoded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_encode(raw.as_bytes()), encoded);
            assert_eq!(base64_decode(encoded).as_deref(), Some(raw.as_bytes()));
        }
        assert_eq!(base64_decode("_-8").as_deref(), Some(&[0xff, 0xef][..]));
        assert_eq!(base64_decode("a"), None);
        assert_eq!(base64_decode("a$=="), None);
    }
}
