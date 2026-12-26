//! A minimal blocking S3 client: the five object requests backups need, signed with AWS Signature
//! Version 4 and addressed path-style, which AWS S3, Cloudflare R2, and S3-compatible servers
//! all accept.

use std::fmt::Write as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ring::{digest, hmac};
use ureq::http::{Request, StatusCode};

use crate::BackupError;

/// Largest object read back: a compressed segment or source map.
const MAX_OBJECT_BYTES: u64 = 256 << 20;
/// Waits before the second and third attempt of a request.
const RETRY_AFTER: [Duration; 2] = [Duration::from_millis(500), Duration::from_secs(2)];

/// AWS-style credentials. Deliberately not `Debug`.
#[derive(Clone)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl Credentials {
    /// `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optionally `AWS_SESSION_TOKEN`.
    pub fn from_env() -> Result<Self, BackupError> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let (Some(access_key_id), Some(secret_access_key)) =
            (var("AWS_ACCESS_KEY_ID"), var("AWS_SECRET_ACCESS_KEY"))
        else {
            return Err(BackupError::Config(
                "set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY".to_owned(),
            ));
        };
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token: var("AWS_SESSION_TOKEN"),
        })
    }
}

pub(crate) struct S3 {
    agent: ureq::Agent,
    /// `scheme://host[:port]` without a trailing slash.
    endpoint: String,
    host: String,
    region: String,
    bucket: String,
    credentials: Credentials,
}

/// Whether a conditional `PUT` stored the object.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Put {
    Stored,
    AlreadyExists,
}

struct Reply {
    status: StatusCode,
    headers: ureq::http::HeaderMap,
    body: Vec<u8>,
}

impl S3 {
    pub(crate) fn new(
        endpoint: &str,
        region: &str,
        bucket: &str,
        credentials: Credentials,
    ) -> Result<Self, BackupError> {
        let endpoint = endpoint.trim_end_matches('/');
        let host = endpoint
            .strip_prefix("https://")
            .or_else(|| endpoint.strip_prefix("http://"))
            .filter(|host| !host.is_empty() && !host.contains(['/', '?', '#', '@']))
            .ok_or_else(|| {
                BackupError::Config(format!(
                    "endpoint `{endpoint}` must be http(s)://host[:port]"
                ))
            })?;
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            // A redirect would need a new signature; S3 only redirects to another region.
            .max_redirects(0)
            .timeout_connect(Some(Duration::from_secs(10)))
            .timeout_global(Some(Duration::from_secs(300)))
            .user_agent(concat!("lumen-pulse/", env!("CARGO_PKG_VERSION")))
            .build();
        Ok(Self {
            agent: config.new_agent(),
            host: host.to_owned(),
            endpoint: endpoint.to_owned(),
            region: region.to_owned(),
            bucket: bucket.to_owned(),
            credentials,
        })
    }

    /// Stores `body` under `key`; with `only_if_new`, unless the key already exists.
    pub(crate) fn put(
        &self,
        key: &str,
        body: &[u8],
        metadata: &[(&str, &str)],
        only_if_new: bool,
    ) -> Result<Put, BackupError> {
        let mut headers: Vec<(String, String)> = metadata
            .iter()
            .map(|(name, value)| (format!("x-amz-meta-{name}"), (*value).to_owned()))
            .collect();
        headers.push(("content-type".to_owned(), "application/gzip".to_owned()));
        if only_if_new {
            headers.push(("if-none-match".to_owned(), "*".to_owned()));
        }
        let reply = self.request("PUT", key, &[], &headers, body)?;
        match reply.status {
            StatusCode::PRECONDITION_FAILED if only_if_new => Ok(Put::AlreadyExists),
            status if status.is_success() => Ok(Put::Stored),
            _ => Err(refused("PUT", key, &reply)),
        }
    }

    pub(crate) fn get(&self, key: &str) -> Result<Vec<u8>, BackupError> {
        let reply = self.request("GET", key, &[], &[], &[])?;
        if reply.status.is_success() {
            Ok(reply.body)
        } else {
            Err(refused("GET", key, &reply))
        }
    }

    /// One `x-amz-meta-*` value per name, or an error if the object or a value is missing.
    pub(crate) fn metadata<const N: usize>(
        &self,
        key: &str,
        names: [&str; N],
    ) -> Result<[String; N], BackupError> {
        let reply = self.request("HEAD", key, &[], &[], &[])?;
        if !reply.status.is_success() {
            return Err(refused("HEAD", key, &reply));
        }
        let value = |name: &str| {
            reply
                .headers
                .get(format!("x-amz-meta-{name}"))
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let mut missing = None;
        let values = names.map(|name| {
            value(name).unwrap_or_else(|| {
                missing = Some(name);
                String::new()
            })
        });
        match missing {
            Some(name) => Err(BackupError::Corrupt(format!(
                "`{key}` has no `{name}` metadata"
            ))),
            None => Ok(values),
        }
    }

    pub(crate) fn delete(&self, key: &str) -> Result<(), BackupError> {
        let reply = self.request("DELETE", key, &[], &[], &[])?;
        if reply.status.is_success() || reply.status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(refused("DELETE", key, &reply))
        }
    }

    /// Every key under `prefix`, in order.
    pub(crate) fn list(&self, prefix: &str) -> Result<Vec<String>, BackupError> {
        self.list_all(&[("prefix", prefix)], "Contents", "Key")
    }

    /// The "directories" directly under `prefix`, with their trailing slash.
    pub(crate) fn list_directories(&self, prefix: &str) -> Result<Vec<String>, BackupError> {
        self.list_all(
            &[("prefix", prefix), ("delimiter", "/")],
            "CommonPrefixes",
            "Prefix",
        )
    }

    fn list_all(
        &self,
        filter: &[(&str, &str)],
        element: &str,
        child: &str,
    ) -> Result<Vec<String>, BackupError> {
        let mut found = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = vec![("list-type", "2")];
            query.extend_from_slice(filter);
            if let Some(token) = &token {
                query.push(("continuation-token", token));
            }
            let reply = self.request("GET", "", &query, &[], &[])?;
            if !reply.status.is_success() {
                return Err(refused("LIST", filter[0].1, &reply));
            }
            let xml = String::from_utf8_lossy(&reply.body);
            found.extend(
                elements(&xml, element)
                    .filter_map(|entry| elements(entry, child).next())
                    .map(unescape),
            );
            token = elements(&xml, "NextContinuationToken").next().map(unescape);
            if token.is_none() {
                return Ok(found);
            }
        }
    }

    /// Sends a request, again if the connection fails or the service is overloaded.
    fn request(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, &str)],
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<Reply, BackupError> {
        let mut waits = RETRY_AFTER.iter();
        loop {
            let outcome = self.send(method, key, query, headers, body);
            let transient = match &outcome {
                Ok(reply) => {
                    reply.status.is_server_error()
                        || matches!(
                            reply.status,
                            StatusCode::TOO_MANY_REQUESTS
                                | StatusCode::REQUEST_TIMEOUT
                                // S3's answer to a conditional PUT racing another request.
                                | StatusCode::CONFLICT
                        )
                }
                Err(_) => true,
            };
            match waits.next() {
                Some(wait) if transient => std::thread::sleep(*wait),
                _ => return outcome,
            }
        }
    }

    fn send(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, &str)],
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<Reply, BackupError> {
        let mut path = format!("/{}", encode(&self.bucket, false));
        if !key.is_empty() {
            path.push('/');
            path.push_str(&encode(key, true));
        }
        let query = canonical_query(query);
        let mut headers = headers.to_vec();
        headers.push(("host".to_owned(), self.host.clone()));
        headers.push(("x-amz-content-sha256".to_owned(), sha256_hex(body)));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let timestamp = amz_date(now);
        headers.push(("x-amz-date".to_owned(), timestamp.clone()));
        if let Some(token) = &self.credentials.session_token {
            headers.push(("x-amz-security-token".to_owned(), token.clone()));
        }
        let authorization = authorization(
            &self.credentials,
            &self.region,
            &timestamp,
            method,
            &path,
            &query,
            &mut headers,
        );

        let mut uri = format!("{}{path}", self.endpoint);
        if !query.is_empty() {
            uri.push('?');
            uri.push_str(&query);
        }
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in &headers {
            request = request.header(name, value);
        }
        let request = request.header("authorization", authorization);
        let outcome = if method == "PUT" {
            request
                .body(body)
                .map_err(ureq::Error::from)
                .and_then(|request| self.agent.run(request))
        } else {
            request
                .body(())
                .map_err(ureq::Error::from)
                .and_then(|request| self.agent.run(request))
        };
        let transport = |source| BackupError::Transport {
            request: format!("{method} {}{path}", self.endpoint),
            source: Box::new(source),
        };
        let mut response = outcome.map_err(transport)?;
        let body = response
            .body_mut()
            .with_config()
            .limit(MAX_OBJECT_BYTES)
            .read_to_vec()
            .map_err(transport)?;
        Ok(Reply {
            status: response.status(),
            headers: response.headers().clone(),
            body,
        })
    }
}

fn refused(request: &str, key: &str, reply: &Reply) -> BackupError {
    let xml = String::from_utf8_lossy(&reply.body);
    let part = |name| elements(&xml, name).next().map(unescape);
    let reason = match (part("Code"), part("Message")) {
        (Some(code), Some(message)) => format!(" ({code}: {message})"),
        (Some(reason), None) | (None, Some(reason)) => format!(" ({reason})"),
        (None, None) => String::new(),
    };
    BackupError::Refused {
        request: format!("{request} {key}"),
        status: reply.status.as_u16(),
        reason,
    }
}

/// The contents of every `<name>` element in `xml`. S3 responses are flat and attribute-free, so
/// this needs no XML parser.
fn elements<'x>(xml: &'x str, name: &str) -> impl Iterator<Item = &'x str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut rest = xml;
    std::iter::from_fn(move || {
        let start = rest.find(&open)? + open.len();
        let length = rest[start..].find(&close)?;
        let content = &rest[start..start + length];
        rest = &rest[start + length + close.len()..];
        Some(content)
    })
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#34;", "\"")
        .replace("&apos;", "'")
        .replace("&#39;", "'")
        .replace("&amp;", "&")
}

/// Percent-encodes everything but RFC 3986 unreserved characters (and `/` in keys), as Signature
/// Version 4 requires.
fn encode(text: &str, keep_slashes: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'.' | b'_' | b'~')
            || (keep_slashes && byte == b'/')
        {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn canonical_query(query: &[(&str, &str)]) -> String {
    let mut pairs: Vec<String> = query
        .iter()
        .map(|(name, value)| format!("{}={}", encode(name, false), encode(value, false)))
        .collect();
    pairs.sort();
    pairs.join("&")
}

/// The `Authorization` header of a request; sorts `headers`, all of which are signed.
fn authorization(
    credentials: &Credentials,
    region: &str,
    timestamp: &str,
    method: &str,
    path: &str,
    query: &str,
    headers: &mut [(String, String)],
) -> String {
    headers.sort();
    let mut canonical = format!("{method}\n{path}\n{query}\n");
    let mut payload_hash = "";
    for (name, value) in &*headers {
        let _ = writeln!(canonical, "{name}:{}", value.trim());
        if name == "x-amz-content-sha256" {
            payload_hash = value;
        }
    }
    let signed: Vec<&str> = headers.iter().map(|(name, _)| name.as_str()).collect();
    let signed = signed.join(";");
    let _ = write!(canonical, "\n{signed}\n{payload_hash}");

    let date = &timestamp[..8];
    let scope = format!("{date}/{region}/s3/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let secret = format!("AWS4{}", credentials.secret_access_key);
    let key = [date, region, "s3", "aws4_request", &to_sign].iter().fold(
        secret.into_bytes(),
        |key, message| {
            hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &key), message.as_bytes())
                .as_ref()
                .to_vec()
        },
    );
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
        credentials.access_key_id,
        hex(&key)
    )
}

fn sha256_hex(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, data).as_ref())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// `YYYYMMDD'T'HHMMSS'Z'` in UTC.
fn amz_date(epoch_seconds: u64) -> String {
    let (days, seconds) = (epoch_seconds / 86_400, epoch_seconds % 86_400);
    // Days since 0000-03-01, in 400-year eras of 146,097 days: years that start in March end
    // with the leap day.
    let days = days + 719_468;
    let (era, day_of_era) = (days / 146_097, days % 146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = era * 400 + year_of_era + u64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    /// The examples of the S3 API reference, "Signature Calculations for the Authorization
    /// Header".
    fn signature(method: &str, path: &str, query: &str, extra: &[(&str, &str)]) -> String {
        let credentials = Credentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_owned(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned(),
            session_token: None,
        };
        let mut headers: Vec<(String, String)> = [
            ("host", "examplebucket.s3.amazonaws.com"),
            ("x-amz-date", "20130524T000000Z"),
        ]
        .iter()
        .chain(extra)
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
        let header = authorization(
            &credentials,
            "us-east-1",
            "20130524T000000Z",
            method,
            path,
            query,
            &mut headers,
        );
        header.rsplit('=').next().unwrap_or_default().to_owned()
    }

    #[test]
    fn signs_like_the_s3_reference_examples() {
        assert_eq!(
            signature(
                "GET",
                "/test.txt",
                "",
                &[
                    ("range", "bytes=0-9"),
                    ("x-amz-content-sha256", EMPTY_SHA256)
                ]
            ),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        let body_hash = sha256_hex(b"Welcome to Amazon S3.");
        assert_eq!(
            signature(
                "PUT",
                &format!("/{}", encode("test$file.text", true)),
                "",
                &[
                    ("date", "Fri, 24 May 2013 00:00:00 GMT"),
                    ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
                    ("x-amz-content-sha256", &body_hash)
                ]
            ),
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
        assert_eq!(
            signature(
                "GET",
                "/",
                &canonical_query(&[("prefix", "J"), ("max-keys", "2")]),
                &[("x-amz-content-sha256", EMPTY_SHA256)]
            ),
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
        );
    }

    #[test]
    fn formats_dates_in_utc() {
        assert_eq!(amz_date(0), "19700101T000000Z");
        assert_eq!(amz_date(951_782_399), "20000228T235959Z");
        assert_eq!(amz_date(951_782_400), "20000229T000000Z");
        assert_eq!(amz_date(1_369_353_600), "20130524T000000Z");
        assert_eq!(amz_date(1_798_761_599), "20261231T235959Z");
        assert_eq!(amz_date(4_107_542_400), "21000301T000000Z");
    }

    #[test]
    fn reads_flat_xml() {
        let xml = "<R><Contents><Key>a/1</Key><Size>3</Size></Contents>\
                   <Contents><Key>a&amp;b/2</Key></Contents>\
                   <NextContinuationToken>x&#34;=</NextContinuationToken></R>";
        let keys: Vec<String> = elements(xml, "Contents")
            .filter_map(|c| elements(c, "Key").next())
            .map(unescape)
            .collect();
        assert_eq!(keys, ["a/1", "a&b/2"]);
        let token = elements(xml, "NextContinuationToken").next().map(unescape);
        assert_eq!(token.as_deref(), Some("x\"="));
        assert_eq!(elements("<Key>open", "Key").count(), 0);
    }

    #[test]
    fn refuses_endpoints_it_would_sign_wrongly() {
        let credentials = || Credentials {
            access_key_id: "a".to_owned(),
            secret_access_key: "b".to_owned(),
            session_token: None,
        };
        for endpoint in [
            "s3.example.com",
            "https://",
            "https://h/path",
            "https://u@h",
        ] {
            assert!(
                S3::new(endpoint, "auto", "b", credentials()).is_err(),
                "{endpoint}"
            );
        }
        let s3 = S3::new("http://127.0.0.1:7070/", "auto", "b", credentials()).expect("valid");
        assert_eq!(s3.host, "127.0.0.1:7070");
    }
}
