//! OTLP/HTTP request decoding for Lumen Pulse.
//!
//! Turns the body of a `POST /v1/traces` or `POST /v1/logs` request — binary Protobuf
//! (`application/x-protobuf`) or OTLP/JSON (`application/json`), optionally `gzip`, `deflate`
//! or `zstd` compressed — into [`lumen_pulse_storage`] records, and encodes the matching OTLP responses.
//! This crate performs no I/O beyond in-memory decompression and depends on neither HTTP nor
//! SQLite.

mod convert;
mod json;
pub mod proto;

use std::borrow::Cow;
use std::io::Read;

use flate2::read::{GzDecoder, ZlibDecoder};
use prost::Message;
use ruzstd::decoding::StreamingDecoder;
use thiserror::Error;

pub use convert::{
    LogBatch, SpanBatch, UNKNOWN_SERVICE, any_value_to_json, attributes_to_json, logs_from_request,
    severity_from_number, spans_from_request,
};
use proto::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse, RpcStatus,
};

/// `google.rpc.Code.INVALID_ARGUMENT`, used for malformed export requests.
pub const RPC_INVALID_ARGUMENT: i32 = 3;
/// `google.rpc.Code.RESOURCE_EXHAUSTED`, used for oversized export requests.
pub const RPC_RESOURCE_EXHAUSTED: i32 = 8;
/// `google.rpc.Code.INTERNAL`, used when storage fails.
pub const RPC_INTERNAL: i32 = 13;
/// `google.rpc.Code.UNIMPLEMENTED`, used for unsupported content types or encodings.
pub const RPC_UNIMPLEMENTED: i32 = 12;

/// OTLP/HTTP payload encodings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    Protobuf,
    Json,
}

impl Encoding {
    /// Maps a `Content-Type` header (parameters such as `; charset=utf-8` ignored) to an encoding.
    pub fn from_content_type(content_type: &str) -> Option<Self> {
        let essence = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match essence.as_str() {
            "application/x-protobuf" | "application/protobuf" => Some(Self::Protobuf),
            "application/json" => Some(Self::Json),
            _ => None,
        }
    }

    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Protobuf => "application/x-protobuf",
            Self::Json => "application/json",
        }
    }
}

#[derive(Debug, Error)]
pub enum OtlpError {
    #[error("unsupported content-encoding `{0}` (expected gzip, zstd, deflate, or identity)")]
    UnsupportedContentEncoding(String),
    #[error("decompressed payload exceeds {limit} bytes")]
    PayloadTooLarge { limit: usize },
    #[error("invalid {encoding} payload: {source}")]
    Decompress {
        encoding: &'static str,
        source: std::io::Error,
    },
    #[error("invalid OTLP protobuf payload: {0}")]
    Protobuf(#[from] prost::DecodeError),
    #[error("invalid OTLP JSON payload: {0}")]
    Json(#[from] serde_json::Error),
}

impl OtlpError {
    /// The `google.rpc.Code` an OTLP/HTTP server reports for this error.
    pub const fn rpc_code(&self) -> i32 {
        match self {
            Self::UnsupportedContentEncoding(_) => RPC_UNIMPLEMENTED,
            Self::PayloadTooLarge { .. } => RPC_RESOURCE_EXHAUSTED,
            Self::Decompress { .. } | Self::Protobuf(_) | Self::Json(_) => RPC_INVALID_ARGUMENT,
        }
    }
}

/// Smallest zstd window accepted regardless of `limit`: 8 MiB covers every standard level.
const MIN_ZSTD_WINDOW: u64 = 8 << 20;

/// Undoes `Content-Encoding` (`gzip`, `zstd`, `deflate`), refusing to inflate past `limit`
/// bytes (zip-bomb guard).
pub fn decompress<'a>(
    body: &'a [u8],
    content_encoding: Option<&str>,
    limit: usize,
) -> Result<Cow<'a, [u8]>, OtlpError> {
    let coding = content_encoding.map_or_else(String::new, |c| c.trim().to_ascii_lowercase());
    let (name, reader): (&'static str, Box<dyn Read + 'a>) = match coding.as_str() {
        "" | "identity" => {
            if body.len() > limit {
                return Err(OtlpError::PayloadTooLarge { limit });
            }
            return Ok(Cow::Borrowed(body));
        }
        "gzip" | "x-gzip" => ("gzip", Box::new(GzDecoder::new(body))),
        "deflate" => ("deflate", Box::new(ZlibDecoder::new(body))),
        "zstd" => return zstd_decode(body, limit).map(Cow::Owned),
        other => return Err(OtlpError::UnsupportedContentEncoding(other.to_owned())),
    };
    let mut out = Vec::new();
    reader
        .take(limit as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|source| OtlpError::Decompress {
            encoding: name,
            source,
        })?;
    if out.len() > limit {
        return Err(OtlpError::PayloadTooLarge { limit });
    }
    Ok(Cow::Owned(out))
}

/// Decodes every zstd frame in `body` (concatenated frames decode to the concatenation of their
/// contents; skippable frames are skipped), stopping as soon as the output exceeds `limit`.
/// Frames may not declare a window larger than `max(limit, 8 MiB)`, so a hostile header cannot
/// force a large allocation.
fn zstd_decode(body: &[u8], limit: usize) -> Result<Vec<u8>, OtlpError> {
    let invalid = |source: std::io::Error| OtlpError::Decompress {
        encoding: "zstd",
        source,
    };
    let max_window = (limit as u64).max(MIN_ZSTD_WINDOW);
    let mut out = Vec::new();
    let mut rest = body;
    loop {
        // RFC 8878 §3.1.2: magic 0x184D2A5? (little-endian), u32 LE size, then that many bytes.
        if let [0x50..=0x5F, 0x2A, 0x4D, 0x18, a, b, c, d, after @ ..] = rest {
            let size = u32::from_le_bytes([*a, *b, *c, *d]) as usize;
            let Some(next) = after.get(size..) else {
                return Err(invalid(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated skippable frame",
                )));
            };
            rest = next;
            if rest.is_empty() {
                return Ok(out);
            }
            continue;
        }
        let mut frame = StreamingDecoder::new_with_max_window_size(rest, max_window)
            .map_err(|err| invalid(std::io::Error::other(err)))?;
        let budget = (limit + 1).saturating_sub(out.len()) as u64;
        frame
            .by_ref()
            .take(budget)
            .read_to_end(&mut out)
            .map_err(invalid)?;
        if out.len() > limit {
            return Err(OtlpError::PayloadTooLarge { limit });
        }
        rest = frame.into_inner();
        if rest.is_empty() {
            return Ok(out);
        }
    }
}

pub fn decode_trace_request(
    body: &[u8],
    encoding: Encoding,
) -> Result<ExportTraceServiceRequest, OtlpError> {
    Ok(match encoding {
        Encoding::Protobuf => ExportTraceServiceRequest::decode(body)?,
        Encoding::Json => serde_json::from_slice(body)?,
    })
}

pub fn decode_log_request(
    body: &[u8],
    encoding: Encoding,
) -> Result<ExportLogsServiceRequest, OtlpError> {
    Ok(match encoding {
        Encoding::Protobuf => ExportLogsServiceRequest::decode(body)?,
        Encoding::Json => serde_json::from_slice(body)?,
    })
}

/// Encodes `ExportTraceServiceResponse`; `partial_success` is set only when spans were rejected.
pub fn encode_trace_response(
    encoding: Encoding,
    rejected_spans: u64,
    error_message: Option<&str>,
) -> Vec<u8> {
    let response = ExportTraceServiceResponse {
        partial_success: (rejected_spans > 0).then(|| ExportTracePartialSuccess {
            rejected_spans: i64::try_from(rejected_spans).unwrap_or(i64::MAX),
            error_message: error_message.unwrap_or_default().to_owned(),
        }),
    };
    match encoding {
        Encoding::Protobuf => response.encode_to_vec(),
        Encoding::Json => serde_json::to_vec(&response).unwrap_or_else(|_| b"{}".to_vec()),
    }
}

/// Encodes `ExportLogsServiceResponse`; `partial_success` is set only when records were rejected.
pub fn encode_logs_response(
    encoding: Encoding,
    rejected_log_records: u64,
    error_message: Option<&str>,
) -> Vec<u8> {
    let response = ExportLogsServiceResponse {
        partial_success: (rejected_log_records > 0).then(|| ExportLogsPartialSuccess {
            rejected_log_records: i64::try_from(rejected_log_records).unwrap_or(i64::MAX),
            error_message: error_message.unwrap_or_default().to_owned(),
        }),
    };
    match encoding {
        Encoding::Protobuf => response.encode_to_vec(),
        Encoding::Json => serde_json::to_vec(&response).unwrap_or_else(|_| b"{}".to_vec()),
    }
}

/// Encodes a `google.rpc.Status` error body in the request's encoding.
pub fn encode_status(encoding: Encoding, code: i32, message: &str) -> Vec<u8> {
    let status = RpcStatus {
        code,
        message: message.to_owned(),
    };
    match encoding {
        Encoding::Protobuf => status.encode_to_vec(),
        Encoding::Json => serde_json::to_vec(&status).unwrap_or_else(|_| b"{}".to_vec()),
    }
}

#[cfg(test)]
mod tests;
