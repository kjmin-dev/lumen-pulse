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
use http::{HeaderMap, Method};

/// Name of the console's session cookie.
pub const SESSION_COOKIE: &str = "lumen_pulse_session";

/// Tokens from the command line; `None` leaves that surface open.
#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    pub ingest_token: Option<String>,
    pub read_token: Option<String>,
}

/// What a request may do, decided from its method, path, and credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Allowed,
    /// Needs the ingest token.
    IngestDenied,
    /// Needs the read token or a session.
    ReadDenied,
}

#[derive(Debug)]
pub struct Auth {
    ingest_token: Option<Vec<u8>>,
    read_token: Option<Vec<u8>>,
    /// The session cookie value issued for the read token (64 hex digits).
    session: String,
}

impl Auth {
    /// Everything open (tests, `bench`).
    pub fn disabled() -> Self {
        Self {
            ingest_token: None,
            read_token: None,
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
            session: secret.iter().fold(String::with_capacity(64), |mut hex, b| {
                let _ = write!(hex, "{b:02x}");
                hex
            }),
        })
    }

    pub fn read_required(&self) -> bool {
        self.read_token.is_some()
    }

    /// Whether the request may proceed to its handler.
    pub fn check(&self, method: &Method, path: &str, headers: &HeaderMap) -> Access {
        if method == Method::OPTIONS && path.starts_with("/v1/") {
            return Access::Allowed;
        }
        if matches!(path, "/v1/traces" | "/v1/logs") {
            return match &self.ingest_token {
                Some(token) if !bearer(headers).is_some_and(|got| equal(got, token)) => {
                    Access::IngestDenied
                }
                _ => Access::Allowed,
            };
        }
        if path.starts_with("/api/") && path != "/api/session" && !self.read_allowed(headers) {
            return Access::ReadDenied;
        }
        Access::Allowed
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

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    fn headers(pairs: &[(http::HeaderName, &str)]) -> HeaderMap {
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
            assert_eq!(auth.check(&Method::POST, path, &none), Access::IngestDenied);
            assert_eq!(auth.check(&Method::POST, path, &good), Access::Allowed);
            assert_eq!(auth.check(&Method::POST, path, &lower), Access::Allowed);
            assert_eq!(
                auth.check(&Method::POST, path, &wrong),
                Access::IngestDenied
            );
            assert_eq!(
                auth.check(&Method::POST, path, &basic),
                Access::IngestDenied
            );
            assert_eq!(auth.check(&Method::OPTIONS, path, &none), Access::Allowed);
        }
        // Browser beacons and liveness stay open.
        assert_eq!(auth.check(&Method::POST, "/v1/rum", &none), Access::Allowed);
        assert_eq!(auth.check(&Method::GET, "/healthz", &none), Access::Allowed);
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
            for path in ["/api/spans", "/api/tail", "/api/traces/abc"] {
                assert_eq!(
                    auth.check(&Method::GET, path, headers),
                    *expected,
                    "{headers:?}"
                );
            }
        }
        assert_eq!(
            auth.check(&Method::POST, "/api/session", &HeaderMap::new()),
            Access::Allowed
        );
        assert!(auth.read_token_matches("read-secret"));
        assert!(!auth.read_token_matches("read-secre"));
        // Another process issues another session.
        assert_ne!(auth.session_cookie(), self::auth().session_cookie());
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
        ] {
            assert_eq!(
                auth.check(&method, path, &HeaderMap::new()),
                Access::Allowed
            );
        }
    }
}
