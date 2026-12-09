//! Optional shared-secret access control for `lumen-pulse serve`.
//!
//! - `--ingest-token` guards OTLP ingestion (`POST /v1/traces`, `POST /v1/logs`): exporters send
//!   `Authorization: Bearer <token>` (the OpenTelemetry SDKs' `OTEL_EXPORTER_OTLP_HEADERS`).
//!   `POST /v1/rum` stays open, since browser beacons cannot hold a secret.
//! - `--read-token` guards the query API and live tail (`/api/*`): scripts send
//!   `Authorization: Bearer <token>`; the console exchanges the token once at
//!   `POST /api/session` for an `HttpOnly`, `SameSite=Strict` session cookie, which
//!   `EventSource` also sends. Sessions are random per server process, so a restart signs
//!   everyone out.
//!
//! `/healthz`, CORS preflights, and `GET /api/session` (whether a sign-in is needed) are always
//! open. Without a token flag the matching routes are open, as before. Tokens and sessions are
//! compared in constant time. Run a TLS-terminating proxy in front of a server reachable by
//! others: the tokens travel in plain HTTP headers.

use std::fmt::Write as _;

use http::header::{AUTHORIZATION, COOKIE};
use http::{HeaderMap, HeaderName, Method};
use percent_encoding::percent_decode_str;

/// Name of the console's session cookie.
pub const SESSION_COOKIE: &str = "lumen_pulse_session";
const X_SENTRY_AUTH: HeaderName = HeaderName::from_static("x-sentry-auth");

/// Sentry-compatible ingestion endpoint kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SentryEndpoint {
    Envelope,
    Store,
}

/// Parses `/api/{project}/envelope[/]` or `/api/{project}/store[/]`, returning `(project, kind)`.
pub fn parse_sentry_route(path: &str) -> Option<(&str, SentryEndpoint)> {
    let rest = path.strip_prefix("/api/")?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let (project, endpoint) = rest.split_once('/')?;
    if project.is_empty()
        || project.len() > 64
        || !project
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return None;
    }
    let kind = match endpoint {
        "envelope" => SentryEndpoint::Envelope,
        "store" => SentryEndpoint::Store,
        _ => return None,
    };
    Some((project, kind))
}

/// Tokens from the command line; `None` leaves that surface open.
#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    pub ingest_token: Option<String>,
    pub read_token: Option<String>,
    pub sentry_key: Option<String>,
}

/// What a request may do, decided from its method, path, and credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Allowed,
    /// Needs the ingest token.
    IngestDenied,
    /// Needs the read token or a session.
    ReadDenied,
    /// Needs the Sentry DSN key (or ingest token when `--sentry-key` is unset).
    SentryDenied,
}

#[derive(Debug)]
pub struct Auth {
    ingest_token: Option<Vec<u8>>,
    read_token: Option<Vec<u8>>,
    sentry_key: Option<Vec<u8>>,
    /// The session cookie value issued for the read token (64 hex digits).
    session: String,
}

impl Auth {
    /// Everything open (tests, `bench`).
    pub fn disabled() -> Self {
        Self {
            ingest_token: None,
            read_token: None,
            sentry_key: None,
            session: String::new(),
        }
    }

    /// Fails only if the operating system has no random source for the session secret.
    pub fn new(config: AuthConfig) -> Result<Self, getrandom::Error> {
        let mut secret = [0_u8; 32];
        getrandom::fill(&mut secret)?;
        Ok(Self {
            ingest_token: config.ingest_token.map(String::into_bytes),
            read_token: config.read_token.map(String::into_bytes),
            sentry_key: config.sentry_key.map(String::into_bytes),
            session: secret.iter().fold(String::with_capacity(64), |mut hex, b| {
                let _ = write!(hex, "{b:02x}");
                hex
            }),
        })
    }

    pub fn read_required(&self) -> bool {
        self.read_token.is_some()
    }

    /// Whether the request may proceed to its handler. Checked before any request body is read.
    pub fn check(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        headers: &HeaderMap,
    ) -> Access {
        let is_sentry = parse_sentry_route(path).is_some();
        if method == Method::OPTIONS && (path.starts_with("/v1/") || is_sentry) {
            return Access::Allowed;
        }
        if is_sentry {
            return self.check_sentry(query, headers);
        }
        if matches!(path, "/v1/traces" | "/v1/logs") {
            return match &self.ingest_token {
                Some(token) if !bearer(headers).is_some_and(|got| equal(got, token)) => {
                    Access::IngestDenied
                }
                _ => Access::Allowed,
            };
        }
        // Uploading source maps from CI (`--ingest-token`) or the console (`--read-token`).
        if method == Method::POST && path == "/api/sourcemaps" {
            if self.ingest_token.is_none() && self.read_token.is_none() {
                return Access::Allowed;
            }
            if let Some(token) = &self.ingest_token
                && bearer(headers).is_some_and(|got| equal(got, token))
            {
                return Access::Allowed;
            }
            if self.read_token.is_some() && self.read_allowed(headers) {
                return Access::Allowed;
            }
            return if self.read_token.is_some() {
                Access::ReadDenied
            } else {
                Access::IngestDenied
            };
        }
        if path.starts_with("/api/") && path != "/api/session" && !self.read_allowed(headers) {
            return Access::ReadDenied;
        }
        Access::Allowed
    }

    fn check_sentry(&self, query: Option<&str>, headers: &HeaderMap) -> Access {
        let required = self.sentry_key.as_deref().or(self.ingest_token.as_deref());
        let Some(secret) = required else {
            return Access::Allowed;
        };
        if bearer(headers).is_some_and(|got| equal(got, secret)) {
            return Access::Allowed;
        }
        if let Some(header) = headers.get(&X_SENTRY_AUTH).and_then(|v| v.to_str().ok())
            && lumen_pulse_sourcemap::extract_sentry_key_from_auth(header)
                .is_some_and(|got| equal(got.as_bytes(), secret))
        {
            return Access::Allowed;
        }
        if let Some(raw_q) = query
            && query_sentry_key(raw_q).is_some_and(|got| equal(got.as_bytes(), secret))
        {
            return Access::Allowed;
        }
        Access::SentryDenied
    }

    /// Whether the request carries the read token or a valid session (always, without one).
    pub fn read_allowed(&self, headers: &HeaderMap) -> bool {
        let Some(token) = &self.read_token else {
            return true;
        };
        bearer(headers).is_some_and(|got| equal(got, token))
            || cookie(headers, SESSION_COOKIE)
                .is_some_and(|got| equal(got, self.session.as_bytes()))
    }

    /// Checks a token offered at `POST /api/session`.
    pub fn read_token_matches(&self, offered: &str) -> bool {
        self.read_token
            .as_deref()
            .is_some_and(|token| equal(offered.as_bytes(), token))
    }

    /// `Set-Cookie` value that signs the console in.
    pub fn session_cookie(&self) -> String {
        format!(
            "{SESSION_COOKIE}={}; Path=/api; HttpOnly; SameSite=Strict",
            self.session
        )
    }
}

/// `Set-Cookie` value that signs the console out.
pub fn cleared_session_cookie() -> String {
    format!("{SESSION_COOKIE}=; Path=/api; HttpOnly; SameSite=Strict; Max-Age=0")
}

fn bearer(headers: &HeaderMap) -> Option<&[u8]> {
    let value = headers.get(AUTHORIZATION)?.as_bytes();
    let (scheme, token) = value.split_at_checked(7)?;
    scheme
        .eq_ignore_ascii_case(b"bearer ")
        .then(|| token.trim_ascii())
}

fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a [u8]> {
    headers
        .get_all(COOKIE)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&b| b == b';'))
        .find_map(|pair| {
            let pair = pair.trim_ascii();
            let (key, value) = pair.split_at_checked(name.len())?;
            (key == name.as_bytes())
                .then_some(value)?
                .strip_prefix(b"=")
        })
}

/// Compares secrets in time that depends only on their lengths.
fn equal(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0_u8, |diff, (x, y)| diff | (x ^ y)) == 0
}

fn query_sentry_key(raw: &str) -> Option<String> {
    raw.split('&').rev().find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        if k == "sentry_key" {
            let decoded = percent_decode_str(&v.replace('+', " "))
                .decode_utf8_lossy()
                .into_owned();
            (!decoded.is_empty()).then_some(decoded)
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    fn headers(pairs: &[(HeaderName, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(name, HeaderValue::from_str(value).expect("header"));
        }
        map
    }

    fn auth() -> Auth {
        Auth::new(AuthConfig {
            ingest_token: Some("in-secret".to_owned()),
            read_token: Some("read-secret".to_owned()),
            sentry_key: Some("sentry-secret".to_owned()),
        })
        .expect("auth")
    }

    #[test]
    fn ingest_needs_the_ingest_bearer_token() {
        let auth = auth();
        let none = HeaderMap::new();
        let good = headers(&[(AUTHORIZATION, "Bearer in-secret")]);
        let lower = headers(&[(AUTHORIZATION, "bearer  in-secret ")]);
        let wrong = headers(&[(AUTHORIZATION, "Bearer read-secret")]);
        let basic = headers(&[(AUTHORIZATION, "Basic in-secret")]);
        for path in ["/v1/traces", "/v1/logs"] {
            assert_eq!(
                auth.check(&Method::POST, path, None, &none),
                Access::IngestDenied
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &good),
                Access::Allowed
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &lower),
                Access::Allowed
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &wrong),
                Access::IngestDenied
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &basic),
                Access::IngestDenied
            );
            assert_eq!(
                auth.check(&Method::OPTIONS, path, None, &none),
                Access::Allowed
            );
        }
        // Browser beacons and liveness stay open.
        assert_eq!(
            auth.check(&Method::POST, "/v1/rum", None, &none),
            Access::Allowed
        );
        assert_eq!(
            auth.check(&Method::GET, "/healthz", None, &none),
            Access::Allowed
        );
    }

    #[test]
    fn reads_need_the_read_token_or_a_session() {
        let auth = auth();
        let session = auth.session_cookie();
        let value = session.split(';').next().expect("pair").to_owned();
        assert_eq!(value.len(), SESSION_COOKIE.len() + 1 + 64);
        let cases = [
            (HeaderMap::new(), Access::ReadDenied),
            (
                headers(&[(AUTHORIZATION, "Bearer read-secret")]),
                Access::Allowed,
            ),
            (
                headers(&[(AUTHORIZATION, "Bearer in-secret")]),
                Access::ReadDenied,
            ),
            (
                headers(&[(COOKIE, &format!("theme=dark; {value}"))]),
                Access::Allowed,
            ),
            (
                headers(&[(COOKIE, "theme=dark"), (COOKIE, &value)]),
                Access::Allowed,
            ),
            (
                headers(&[(COOKIE, &format!("{SESSION_COOKIE}=00"))]),
                Access::ReadDenied,
            ),
            (
                headers(&[(COOKIE, &format!("x{value}"))]),
                Access::ReadDenied,
            ),
        ];
        for (headers, expected) in &cases {
            for path in [
                "/api/spans",
                "/api/tail",
                "/api/traces/abc",
                "/api/sourcemaps",
            ] {
                assert_eq!(
                    auth.check(&Method::GET, path, None, headers),
                    *expected,
                    "{headers:?}"
                );
            }
        }
        assert_eq!(
            auth.check(&Method::POST, "/api/session", None, &HeaderMap::new()),
            Access::Allowed
        );
        assert!(auth.read_token_matches("read-secret"));
        assert!(!auth.read_token_matches("read-secre"));
        // Another process issues another session.
        assert_ne!(auth.session_cookie(), self::auth().session_cookie());
    }

    #[test]
    fn sentry_and_sourcemap_upload_auth() {
        let auth = auth();
        let none = HeaderMap::new();
        let x_good = headers(&[(
            X_SENTRY_AUTH,
            "Sentry sentry_version=7, sentry_key=sentry-secret",
        )]);
        let x_bad = headers(&[(X_SENTRY_AUTH, "Sentry sentry_version=7, sentry_key=wrong")]);
        for path in [
            "/api/1/envelope/",
            "/api/frontend/envelope",
            "/api/1/store/",
        ] {
            assert_eq!(
                auth.check(&Method::OPTIONS, path, None, &none),
                Access::Allowed
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &none),
                Access::SentryDenied
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &x_good),
                Access::Allowed
            );
            assert_eq!(
                auth.check(&Method::POST, path, None, &x_bad),
                Access::SentryDenied
            );
            assert_eq!(
                auth.check(
                    &Method::POST,
                    path,
                    Some("sentry_version=7&sentry_key=sentry-secret"),
                    &none
                ),
                Access::Allowed
            );
        }
        // When --sentry-key is unset, --ingest-token protects Sentry endpoints.
        let ingest_only = Auth::new(AuthConfig {
            ingest_token: Some("in-secret".to_owned()),
            read_token: None,
            sentry_key: None,
        })
        .expect("auth");
        assert_eq!(
            ingest_only.check(&Method::POST, "/api/1/envelope/", None, &none),
            Access::SentryDenied
        );
        assert_eq!(
            ingest_only.check(
                &Method::POST,
                "/api/1/envelope/",
                Some("sentry_key=in-secret"),
                &none
            ),
            Access::Allowed
        );

        // POST /api/sourcemaps accepts either ingest token (CI) or read token (console).
        assert_eq!(
            auth.check(&Method::POST, "/api/sourcemaps", None, &none),
            Access::ReadDenied
        );
        assert_eq!(
            auth.check(
                &Method::POST,
                "/api/sourcemaps",
                None,
                &headers(&[(AUTHORIZATION, "Bearer in-secret")])
            ),
            Access::Allowed
        );
        assert_eq!(
            auth.check(
                &Method::POST,
                "/api/sourcemaps",
                None,
                &headers(&[(AUTHORIZATION, "Bearer read-secret")])
            ),
            Access::Allowed
        );
    }

    #[test]
    fn without_tokens_everything_is_open() {
        let auth = Auth::disabled();
        assert!(!auth.read_required());
        assert!(!auth.read_token_matches(""));
        for (method, path) in [
            (Method::POST, "/v1/traces"),
            (Method::GET, "/api/spans"),
            (Method::GET, "/api/tail"),
            (Method::POST, "/api/1/envelope/"),
            (Method::POST, "/api/sourcemaps"),
        ] {
            assert_eq!(
                auth.check(&method, path, None, &HeaderMap::new()),
                Access::Allowed
            );
        }
    }
}
