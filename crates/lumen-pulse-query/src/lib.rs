use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum QueryParseError {
    #[error("unterminated quoted string in query")]
    UnterminatedQuote,
    #[error("invalid duration predicate `{0}` (expected e.g. `>150ms`, `>=2s`, `<50ms`)")]
    InvalidDuration(String),
    #[error("invalid limit value `{0}`")]
    InvalidLimit(String),
    #[error("unknown pipe stage `{0}`")]
    UnknownPipeStage(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompareOp {
    Gt,
    Gte,
    Lt,
    Lte,
}

impl CompareOp {
    pub const fn sql_op(self) -> &'static str {
        match self {
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::Lt => "<",
            Self::Lte => "<=",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedQuery {
    pub service: Option<String>,
    pub status: Option<String>,
    pub level: Option<String>,
    pub duration_filter: Option<(CompareOp, u64)>,
    pub text_terms: Vec<String>,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlParam {
    Text(String),
    Int(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledSql {
    pub where_clause: String,
    pub params: Vec<SqlParam>,
    pub limit: u32,
}

/// Parses a pipe-filter query such as:
/// `service:checkout status:error duration:>150ms "deadline exceeded" | limit 50`
pub fn parse_query(raw: &str) -> Result<ParsedQuery, QueryParseError> {
    let mut parts = raw.split('|');
    let filter_part = parts.next().unwrap_or("");
    let mut limit = 100_u32;

    for pipe in parts {
        let tokens: Vec<&str> = pipe.split_whitespace().collect();
        match tokens.as_slice() {
            ["limit", n] => {
                limit = n
                    .parse::<u32>()
                    .ok()
                    .filter(|&v| v > 0 && v <= 10_000)
                    .ok_or_else(|| QueryParseError::InvalidLimit((*n).to_owned()))?;
            }
            [] => {}
            other => {
                return Err(QueryParseError::UnknownPipeStage(other.join(" ")));
            }
        }
    }

    let tokens = tokenize_filters(filter_part)?;
    let mut service = None;
    let mut status = None;
    let mut level = None;
    let mut duration_filter = None;
    let mut text_terms = Vec::new();

    for token in tokens {
        if let Some(val) = token.strip_prefix("service:") {
            if !val.is_empty() {
                service = Some(val.to_owned());
            }
        } else if let Some(val) = token.strip_prefix("status:") {
            if !val.is_empty() {
                status = Some(val.to_owned());
            }
        } else if let Some(val) = token.strip_prefix("level:") {
            if !val.is_empty() {
                level = Some(val.to_owned());
            }
        } else if let Some(val) = token.strip_prefix("duration:") {
            duration_filter = Some(parse_duration_expr(val)?);
        } else if !token.is_empty() {
            text_terms.push(token);
        }
    }

    Ok(ParsedQuery {
        service,
        status,
        level,
        duration_filter,
        text_terms,
        limit,
    })
}

impl ParsedQuery {
    /// Compiles span predicates into parameterized SQL (`?1`, `?2`, ...) without string interpolation of user values.
    pub fn compile_span_sql(&self) -> CompiledSql {
        let mut clauses = Vec::new();
        let mut params = Vec::new();

        if let Some(svc) = &self.service {
            params.push(SqlParam::Text(svc.clone()));
            clauses.push(format!("service = ?{}", params.len()));
        }
        if let Some(st) = &self.status {
            params.push(SqlParam::Text(st.clone()));
            clauses.push(format!("status = ?{}", params.len()));
        }
        if let Some((op, ms)) = self.duration_filter {
            params.push(SqlParam::Int(
                i64::try_from(duration_ms_to_us(ms)).unwrap_or(i64::MAX),
            ));
            clauses.push(format!("duration_us {} ?{}", op.sql_op(), params.len()));
        }
        for term in &self.text_terms {
            // `%`, `_` and `\` in the term are literals, not LIKE wildcards.
            params.push(SqlParam::Text(format!("%{}%", escape_like(term))));
            clauses.push(format!("name LIKE ?{} ESCAPE '\\'", params.len()));
        }

        let where_clause = if clauses.is_empty() {
            "1 = 1".to_owned()
        } else {
            clauses.join(" AND ")
        };
        CompiledSql {
            where_clause,
            params,
            limit: self.limit,
        }
    }

    /// Compiles log predicates using SQLite FTS5 `logs_fts MATCH` for full-text search terms.
    pub fn compile_log_sql(&self) -> CompiledSql {
        let mut clauses = Vec::new();
        let mut params = Vec::new();

        if let Some(svc) = &self.service {
            params.push(SqlParam::Text(svc.clone()));
            clauses.push(format!("l.service = ?{}", params.len()));
        }
        if let Some(lvl) = &self.level {
            params.push(SqlParam::Text(lvl.to_uppercase()));
            clauses.push(format!("l.severity = ?{}", params.len()));
        }
        if !self.text_terms.is_empty() {
            let fts_expr = self
                .text_terms
                .iter()
                .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(" AND ");
            params.push(SqlParam::Text(fts_expr));
            clauses.push(format!(
                "l.id IN (SELECT rowid FROM logs_fts WHERE logs_fts MATCH ?{})",
                params.len()
            ));
        }

        let where_clause = if clauses.is_empty() {
            "1 = 1".to_owned()
        } else {
            clauses.join(" AND ")
        };
        CompiledSql {
            where_clause,
            params,
            limit: self.limit,
        }
    }
}

impl ParsedQuery {
    /// Evaluates the span predicates of [`Self::compile_span_sql`] against one in-memory span,
    /// with identical semantics: exact `service`/`status`, `duration` compared in microseconds,
    /// and each text term as an ASCII case-insensitive substring of the span name (SQLite
    /// `LIKE`). `limit` does not apply to a single record.
    pub fn matches_span(&self, service: &str, status: &str, duration_us: u64, name: &str) -> bool {
        self.service.as_deref().is_none_or(|s| s == service)
            && self.status.as_deref().is_none_or(|s| s == status)
            && self
                .duration_filter
                .is_none_or(|(op, ms)| op.holds(duration_us, duration_ms_to_us(ms)))
            && self
                .text_terms
                .iter()
                .all(|term| contains_ignore_ascii_case(name, term))
    }

    /// Evaluates the non-text log predicates of [`Self::compile_log_sql`] against one in-memory
    /// log record: exact `service` and upper-cased `level` against the severity. Text terms are
    /// FTS5 phrases; check them with [`Self::log_phrases`] and [`LogPhrases::matches`].
    pub fn matches_log_fields(&self, service: &str, severity: &str) -> bool {
        self.service.as_deref().is_none_or(|s| s == service)
            && self
                .level
                .as_deref()
                .is_none_or(|lvl| lvl.to_uppercase() == severity.to_uppercase())
    }

    /// Tokenizes every text term into the phrase FTS5 would search for. `tokenize` must
    /// tokenize exactly like the `logs_fts` table (`lumen_pulse_storage::FtsTokenizer` asks
    /// SQLite itself), since FTS5 phrase matching compares token sequences.
    pub fn log_phrases(&self, mut tokenize: impl FnMut(&str) -> Vec<String>) -> LogPhrases {
        LogPhrases(self.text_terms.iter().map(|term| tokenize(term)).collect())
    }
}

/// The FTS5 phrases (token sequences) of a query's text terms; see [`ParsedQuery::log_phrases`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogPhrases(Vec<Vec<String>>);

impl LogPhrases {
    /// True when the query has no text terms, so any body matches without tokenizing it.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// FTS5 `"p1" AND "p2" ...` semantics over a tokenized body: every phrase must occur as a
    /// contiguous token sequence. A phrase without tokens (e.g. `"!!!"`) matches nothing.
    pub fn matches(&self, body_tokens: &[String]) -> bool {
        self.0.iter().all(|phrase| {
            !phrase.is_empty()
                && body_tokens
                    .windows(phrase.len())
                    .any(|window| window == phrase.as_slice())
        })
    }
}

impl CompareOp {
    /// `lhs <op> rhs`.
    pub const fn holds(self, lhs: u64, rhs: u64) -> bool {
        match self {
            Self::Gt => lhs > rhs,
            Self::Gte => lhs >= rhs,
            Self::Lt => lhs < rhs,
            Self::Lte => lhs <= rhs,
        }
    }
}

/// Converts a DSL millisecond threshold to the microseconds spans are stored in.
pub const fn duration_ms_to_us(ms: u64) -> u64 {
    ms.saturating_mul(1_000)
}

/// Escapes `LIKE` wildcards so `ESCAPE '\'` treats the term literally.
fn escape_like(term: &str) -> String {
    let mut out = String::with_capacity(term.len());
    for ch in term.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// SQLite `LIKE` semantics for a literal pattern: case-insensitive for ASCII letters only.
fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    let (hay, pat) = (haystack.as_bytes(), needle.as_bytes());
    pat.is_empty() || hay.windows(pat.len()).any(|w| w.eq_ignore_ascii_case(pat))
}

fn tokenize_filters(input: &str) -> Result<Vec<String>, QueryParseError> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;

    for ch in input.chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
            }
            c if c.is_whitespace() && !in_quotes => {
                if !current.is_empty() {
                    out.push(std::mem::take(&mut current));
                }
            }
            c => current.push(c),
        }
    }
    if in_quotes {
        return Err(QueryParseError::UnterminatedQuote);
    }
    if !current.is_empty() {
        out.push(current);
    }
    Ok(out)
}

fn parse_duration_expr(raw: &str) -> Result<(CompareOp, u64), QueryParseError> {
    let (op, rest) = if let Some(r) = raw.strip_prefix(">=") {
        (CompareOp::Gte, r)
    } else if let Some(r) = raw.strip_prefix("<=") {
        (CompareOp::Lte, r)
    } else if let Some(r) = raw.strip_prefix('>') {
        (CompareOp::Gt, r)
    } else if let Some(r) = raw.strip_prefix('<') {
        (CompareOp::Lt, r)
    } else {
        return Err(QueryParseError::InvalidDuration(raw.to_owned()));
    };

    let ms = if let Some(num) = rest.strip_suffix("ms") {
        num.parse::<u64>()
            .map_err(|_| QueryParseError::InvalidDuration(raw.to_owned()))?
    } else if let Some(num) = rest.strip_suffix('s') {
        num.parse::<u64>()
            .map_err(|_| QueryParseError::InvalidDuration(raw.to_owned()))?
            .saturating_mul(1_000)
    } else {
        return Err(QueryParseError::InvalidDuration(raw.to_owned()));
    };

    Ok((op, ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_predicates_quotes_and_pipe_limit_safely() {
        let q = parse_query(
            r#"service:checkout status:error duration:>=250ms "connection reset" | limit 25"#,
        )
        .expect("parse");
        assert_eq!(q.service.as_deref(), Some("checkout"));
        assert_eq!(q.status.as_deref(), Some("error"));
        assert_eq!(q.duration_filter, Some((CompareOp::Gte, 250)));
        assert_eq!(q.text_terms, vec!["connection reset"]);
        assert_eq!(q.limit, 25);

        let sql = q.compile_span_sql();
        assert_eq!(
            sql.where_clause,
            "service = ?1 AND status = ?2 AND duration_us >= ?3 AND name LIKE ?4 ESCAPE '\\'"
        );
        assert_eq!(
            sql.params,
            vec![
                SqlParam::Text("checkout".to_owned()),
                SqlParam::Text("error".to_owned()),
                SqlParam::Int(250_000),
                SqlParam::Text("%connection reset%".to_owned()),
            ]
        );
    }

    #[test]
    fn sql_injection_attempts_remain_bound_parameters() {
        let q = parse_query("service:api';DROP_TABLE_spans;--").expect("parse");
        let sql = q.compile_span_sql();
        assert_eq!(sql.where_clause, "service = ?1");
        assert_eq!(
            sql.params,
            vec![SqlParam::Text("api';DROP_TABLE_spans;--".to_owned())]
        );
    }

    #[test]
    fn like_wildcards_in_text_terms_are_escaped() {
        let sql = parse_query(r"100%_done c:\tmp")
            .expect("parse")
            .compile_span_sql();
        assert_eq!(
            sql.params,
            vec![
                SqlParam::Text(r"%100\%\_done%".to_owned()),
                SqlParam::Text(r"%c:\\tmp%".to_owned()),
            ]
        );
    }

    #[test]
    fn span_matching_mirrors_compiled_sql() {
        let q = parse_query("service:checkout status:error duration:>150ms charge").expect("parse");
        assert!(q.matches_span("checkout", "error", 150_001, "POST /Charge"));
        assert!(
            !q.matches_span("checkout", "error", 150_000, "POST /charge"),
            "> is strict"
        );
        assert!(!q.matches_span("checkout", "ok", 900_000, "POST /charge"));
        assert!(!q.matches_span("Checkout", "error", 900_000, "POST /charge"));
        assert!(!q.matches_span("checkout", "error", 900_000, "GET /cart"));

        let sub_ms = parse_query("duration:<1ms").expect("parse");
        assert!(sub_ms.matches_span("a", "ok", 400, "x"));
        assert!(!sub_ms.matches_span("a", "ok", 1_000, "x"));

        let literal = parse_query("50%").expect("parse");
        assert!(literal.matches_span("a", "ok", 0, "cache 50% full"));
        assert!(!literal.matches_span("a", "ok", 0, "cache 500 full"));

        // Logs-only predicates do not constrain spans, exactly like `compile_span_sql`.
        let level = parse_query("level:error").expect("parse");
        assert!(level.matches_span("a", "ok", 0, "x"));
    }

    /// Splits on non-alphanumerics and lower-cases: enough to exercise phrase logic here; the
    /// SQLite-backed tokenizer and its parity with FTS5 are tested in `lumen-pulse-storage`.
    fn simple_tokens(text: &str) -> Vec<String> {
        text.split(|c: char| !c.is_alphanumeric())
            .filter(|t| !t.is_empty())
            .map(str::to_lowercase)
            .collect()
    }

    fn log_matches(dsl: &str, service: &str, severity: &str, body: &str) -> bool {
        let q = parse_query(dsl).expect("parse");
        q.matches_log_fields(service, severity)
            && q.log_phrases(simple_tokens).matches(&simple_tokens(body))
    }

    #[test]
    fn log_matching_uses_fts5_phrase_semantics() {
        let dsl = r#"service:payments level:warn "deadline exceeded""#;
        assert!(log_matches(
            dsl,
            "payments",
            "WARN",
            "upstream DEADLINE-exceeded after 3s"
        ));
        assert!(log_matches(dsl, "payments", "warn", "deadline_exceeded"));
        assert!(!log_matches(
            dsl,
            "payments",
            "WARN",
            "deadline was exceeded"
        ));
        assert!(!log_matches(dsl, "payments", "ERROR", "deadline exceeded"));
        assert!(!log_matches(dsl, "checkout", "WARN", "deadline exceeded"));
        assert!(!log_matches(r#""!!!""#, "a", "INFO", "!!!"), "empty phrase");
        assert!(
            log_matches("a b", "s", "INFO", "b x a"),
            "terms are ANDed, any order"
        );
        // Span-only predicates do not constrain logs, exactly like `compile_log_sql`.
        assert!(log_matches("status:error duration:>1s", "a", "INFO", "x"));
        let none = parse_query("service:a").expect("parse");
        assert!(
            none.log_phrases(|_| unreachable!("no text terms"))
                .is_empty()
        );
    }
}
