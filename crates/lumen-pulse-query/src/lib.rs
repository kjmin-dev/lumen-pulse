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
            params.push(SqlParam::Int(ms as i64));
            clauses.push(format!("duration_ms {} ?{}", op.sql_op(), params.len()));
        }
        for term in &self.text_terms {
            params.push(SqlParam::Text(format!("%{term}%")));
            clauses.push(format!("name LIKE ?{}", params.len()));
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
            "service = ?1 AND status = ?2 AND duration_ms >= ?3 AND name LIKE ?4"
        );
        assert_eq!(sql.params.len(), 4);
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
}
