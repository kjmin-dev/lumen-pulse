use serde::Deserialize;
use thiserror::Error;

/// Sentinel for an unmapped segment or unnamed mapping.
const NONE: u32 = u32::MAX;
/// Number of context lines extracted above and below the target line from `sourcesContent`.
const CONTEXT_RADIUS: usize = 3;
/// Cap on a single source context line so minified single-line files never bloat attributes.
const MAX_CONTEXT_LINE_CHARS: usize = 512;

#[derive(Debug, Error)]
pub enum SourceMapError {
    #[error("invalid source map JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported source map version {0} (expected 3)")]
    UnsupportedVersion(u32),
    #[error("source map is missing both `mappings` and `sections`")]
    MissingMappings,
    #[error("invalid Base64 VLQ at line {line}, byte offset {offset}")]
    InvalidVlq { line: u32, offset: usize },
    #[error("invalid mapping segment at line {line}: expected 1, 4, or 5 fields, got {fields}")]
    InvalidSegment { line: u32, fields: usize },
    #[error("source map {kind} index {index} is out of bounds")]
    IndexOutOfBounds { kind: &'static str, index: i64 },
}

/// Resolved original location in source code (1-based line and column).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginalLocation {
    pub source: String,
    /// 1-based original line number.
    pub line: u32,
    /// 1-based original column number.
    pub column: u32,
    pub name: Option<String>,
    pub pre_context: Vec<String>,
    pub context_line: Option<String>,
    pub post_context: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mapping {
    gen_line: u32,
    gen_col: u32,
    src_line: u32,
    src_col: u32,
    src_idx: u32,
    name_idx: u32,
}

/// Parsed ECMA-426 / Source Map Revision 3 document (standard or indexed `sections`).
#[derive(Debug, Clone)]
pub struct SourceMap {
    file: Option<String>,
    debug_id: Option<String>,
    sources: Vec<String>,
    sources_content: Vec<Option<String>>,
    names: Vec<String>,
    mappings: Vec<Mapping>,
}

#[derive(Deserialize)]
struct RawSourceMap {
    version: u32,
    #[serde(default)]
    file: Option<String>,
    #[serde(default, rename = "sourceRoot")]
    source_root: Option<String>,
    #[serde(default)]
    sources: Vec<Option<String>>,
    #[serde(default, rename = "sourcesContent")]
    sources_content: Vec<Option<String>>,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default)]
    mappings: Option<String>,
    #[serde(default)]
    sections: Option<Vec<RawSection>>,
    #[serde(default, rename = "debugId", alias = "debug_id")]
    debug_id: Option<String>,
}

#[derive(Deserialize)]
struct RawSection {
    offset: RawOffset,
    map: RawSourceMap,
}

#[derive(Deserialize)]
struct RawOffset {
    line: u32,
    column: u32,
}

impl SourceMap {
    /// Parses a Source Map v3 JSON document (standard or indexed `sections`).
    pub fn parse(bytes: &[u8]) -> Result<Self, SourceMapError> {
        let raw: RawSourceMap = serde_json::from_slice(bytes)?;
        Self::from_raw(raw)
    }

    fn from_raw(raw: RawSourceMap) -> Result<Self, SourceMapError> {
        if raw.version != 3 {
            return Err(SourceMapError::UnsupportedVersion(raw.version));
        }

        let mut sources = Vec::new();
        let mut sources_content = Vec::new();
        let mut names = Vec::new();
        let mut mappings = Vec::new();
        let mut debug_id = raw.debug_id.filter(|s| !s.trim().is_empty());

        if let Some(sections) = raw.sections {
            for section in sections {
                let sub = Self::from_raw(section.map)?;
                if debug_id.is_none() {
                    debug_id.clone_from(&sub.debug_id);
                }
                let src_base =
                    u32::try_from(sources.len()).map_err(|_| SourceMapError::IndexOutOfBounds {
                        kind: "sources",
                        index: sources.len() as i64,
                    })?;
                let name_base =
                    u32::try_from(names.len()).map_err(|_| SourceMapError::IndexOutOfBounds {
                        kind: "names",
                        index: names.len() as i64,
                    })?;
                sources.extend(sub.sources);
                sources_content.extend(sub.sources_content);
                names.extend(sub.names);

                for mut m in sub.mappings {
                    let orig_line = m.gen_line;
                    m.gen_line = m.gen_line.saturating_add(section.offset.line);
                    if orig_line == 0 {
                        m.gen_col = m.gen_col.saturating_add(section.offset.column);
                    }
                    if m.src_idx != NONE {
                        m.src_idx = m.src_idx.saturating_add(src_base);
                    }
                    if m.name_idx != NONE {
                        m.name_idx = m.name_idx.saturating_add(name_base);
                    }
                    mappings.push(m);
                }
            }
            mappings.sort_by_key(|m| (m.gen_line, m.gen_col));
            return Ok(Self {
                file: raw.file,
                debug_id,
                sources,
                sources_content,
                names,
                mappings,
            });
        }

        let Some(encoded_mappings) = raw.mappings else {
            return Err(SourceMapError::MissingMappings);
        };

        let root = raw.source_root.as_deref().unwrap_or("");
        sources.reserve(raw.sources.len());
        for src in raw.sources {
            let entry = src.unwrap_or_default();
            sources.push(join_source_root(root, &entry));
        }

        sources_content = raw.sources_content;
        if sources_content.len() < sources.len() {
            sources_content.resize(sources.len(), None);
        }
        names = raw.names;

        decode_mappings(&encoded_mappings, sources.len(), names.len(), &mut mappings)?;
        mappings.sort_by_key(|m| (m.gen_line, m.gen_col));

        Ok(Self {
            file: raw.file,
            debug_id,
            sources,
            sources_content,
            names,
            mappings,
        })
    }

    /// Optional TC39 / Sentry debug ID embedded in the source map.
    pub fn debug_id(&self) -> Option<&str> {
        self.debug_id.as_deref()
    }

    /// Optional generated `file` field from the source map.
    pub fn file(&self) -> Option<&str> {
        self.file.as_deref()
    }

    /// Number of original source entries in the map.
    pub fn sources_len(&self) -> usize {
        self.sources.len()
    }

    /// Total decoded mapping segments.
    pub fn mappings_len(&self) -> usize {
        self.mappings.len()
    }

    /// Looks up a 1-based generated `(line, column)` (the convention used by JS `Error.stack` and
    /// Sentry stack frames).
    pub fn lookup_1based(&self, line: u32, column: u32) -> Option<OriginalLocation> {
        if line == 0 {
            return None;
        }
        self.lookup_0based(line - 1, column.saturating_sub(1))
    }

    /// Looks up a 0-based generated `(line, column)` per ECMA-426 semantics: returns the greatest
    /// mapping on `gen_line` whose generated column is `<= gen_col`.
    pub fn lookup_0based(&self, gen_line: u32, gen_col: u32) -> Option<OriginalLocation> {
        let idx = self
            .mappings
            .partition_point(|m| (m.gen_line, m.gen_col) <= (gen_line, gen_col));
        let mapping = self.mappings.get(idx.checked_sub(1)?)?;
        if mapping.gen_line != gen_line || mapping.src_idx == NONE {
            return None;
        }
        let src_idx = mapping.src_idx as usize;
        let source = self.sources.get(src_idx)?.clone();
        let name = if mapping.name_idx == NONE {
            None
        } else {
            self.names.get(mapping.name_idx as usize).cloned()
        };
        let (pre_context, context_line, post_context) = self
            .sources_content
            .get(src_idx)
            .and_then(Option::as_deref)
            .map_or_else(
                || (Vec::new(), None, Vec::new()),
                |content| extract_context(content, mapping.src_line as usize),
            );
        Some(OriginalLocation {
            source,
            line: mapping.src_line.saturating_add(1),
            column: mapping.src_col.saturating_add(1),
            name,
            pre_context,
            context_line,
            post_context,
        })
    }
}

fn join_source_root(root: &str, source: &str) -> String {
    if root.is_empty() || source.contains("://") || source.starts_with('/') {
        return clean_relative_source(source);
    }
    let joined = if root.ends_with('/') {
        format!("{root}{source}")
    } else {
        format!("{root}/{source}")
    };
    clean_relative_source(&joined)
}

/// Normalizes leading `./` and `../` path segments from Vite/Rollup relative source paths
/// (e.g. `../../src/pricing.ts` -> `src/pricing.ts`) while keeping full URLs intact.
fn clean_relative_source(raw: &str) -> String {
    if raw.contains("://") {
        return raw.to_owned();
    }
    let leading_slash = raw.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for seg in raw.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    if leading_slash {
        format!("/{}", parts.join("/"))
    } else {
        parts.join("/")
    }
}

fn extract_context(
    content: &str,
    line_0based: usize,
) -> (Vec<String>, Option<String>, Vec<String>) {
    let lines: Vec<&str> = content.lines().collect();
    if line_0based >= lines.len() {
        return (Vec::new(), None, Vec::new());
    }
    let start = line_0based.saturating_sub(CONTEXT_RADIUS);
    let end = (line_0based + CONTEXT_RADIUS + 1).min(lines.len());
    let pre = lines[start..line_0based]
        .iter()
        .map(|s| truncate_line(s))
        .collect();
    let current = Some(truncate_line(lines[line_0based]));
    let post = lines[(line_0based + 1)..end]
        .iter()
        .map(|s| truncate_line(s))
        .collect();
    (pre, current, post)
}

fn truncate_line(line: &str) -> String {
    let line = line.strip_suffix('\r').unwrap_or(line);
    if line.chars().count() <= MAX_CONTEXT_LINE_CHARS {
        return line.to_owned();
    }
    let mut out: String = line.chars().take(MAX_CONTEXT_LINE_CHARS).collect();
    out.push('…');
    out
}

fn decode_mappings(
    encoded: &str,
    sources_len: usize,
    names_len: usize,
    out: &mut Vec<Mapping>,
) -> Result<(), SourceMapError> {
    let bytes = encoded.as_bytes();
    let mut pos = 0_usize;
    let mut gen_line = 0_u32;
    let mut gen_col: i64 = 0;
    let mut src_idx: i64 = 0;
    let mut src_line: i64 = 0;
    let mut src_col: i64 = 0;
    let mut name_idx: i64 = 0;

    while pos < bytes.len() {
        match bytes[pos] {
            b';' => {
                gen_line = gen_line.saturating_add(1);
                gen_col = 0;
                pos += 1;
            }
            b',' => {
                pos += 1;
            }
            _ => {
                let mut fields = [0_i64; 5];
                let mut count = 0_usize;
                while pos < bytes.len() && bytes[pos] != b';' && bytes[pos] != b',' {
                    if count == 5 {
                        return Err(SourceMapError::InvalidSegment {
                            line: gen_line,
                            fields: 6,
                        });
                    }
                    let (val, next_pos) = decode_vlq(bytes, pos, gen_line)?;
                    fields[count] = val;
                    count += 1;
                    pos = next_pos;
                }
                match count {
                    1 => {
                        gen_col = checked_add(gen_col, fields[0], "generated column")?;
                        let gen_col_u32 = non_negative_u32(gen_col, "generated column")?;
                        out.push(Mapping {
                            gen_line,
                            gen_col: gen_col_u32,
                            src_line: 0,
                            src_col: 0,
                            src_idx: NONE,
                            name_idx: NONE,
                        });
                    }
                    4 | 5 => {
                        gen_col = checked_add(gen_col, fields[0], "generated column")?;
                        src_idx = checked_add(src_idx, fields[1], "sources")?;
                        src_line = checked_add(src_line, fields[2], "original line")?;
                        src_col = checked_add(src_col, fields[3], "original column")?;
                        let mapped_name = if count == 5 {
                            name_idx = checked_add(name_idx, fields[4], "names")?;
                            if name_idx < 0 || name_idx as usize >= names_len {
                                return Err(SourceMapError::IndexOutOfBounds {
                                    kind: "names",
                                    index: name_idx,
                                });
                            }
                            non_negative_u32(name_idx, "names")?
                        } else {
                            NONE
                        };
                        if src_idx < 0 || src_idx as usize >= sources_len {
                            return Err(SourceMapError::IndexOutOfBounds {
                                kind: "sources",
                                index: src_idx,
                            });
                        }
                        out.push(Mapping {
                            gen_line,
                            gen_col: non_negative_u32(gen_col, "generated column")?,
                            src_line: non_negative_u32(src_line, "original line")?,
                            src_col: non_negative_u32(src_col, "original column")?,
                            src_idx: non_negative_u32(src_idx, "sources")?,
                            name_idx: mapped_name,
                        });
                    }
                    other => {
                        return Err(SourceMapError::InvalidSegment {
                            line: gen_line,
                            fields: other,
                        });
                    }
                }
            }
        }
    }
    Ok(())
}

fn checked_add(a: i64, b: i64, kind: &'static str) -> Result<i64, SourceMapError> {
    a.checked_add(b)
        .ok_or(SourceMapError::IndexOutOfBounds { kind, index: a })
}

fn non_negative_u32(v: i64, kind: &'static str) -> Result<u32, SourceMapError> {
    u32::try_from(v).map_err(|_| SourceMapError::IndexOutOfBounds { kind, index: v })
}

/// Decodes one Base64 VLQ signed integer starting at `pos`.
fn decode_vlq(bytes: &[u8], mut pos: usize, line: u32) -> Result<(i64, usize), SourceMapError> {
    let start = pos;
    let mut acc: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        let &byte = bytes
            .get(pos)
            .ok_or(SourceMapError::InvalidVlq { line, offset: pos })?;
        pos += 1;
        let digit = decode_base64_digit(byte).ok_or(SourceMapError::InvalidVlq {
            line,
            offset: pos - 1,
        })?;
        if shift >= 60 {
            return Err(SourceMapError::InvalidVlq {
                line,
                offset: start,
            });
        }
        let value = u64::from(digit & 0x1f);
        acc |= value << shift;
        if digit & 0x20 == 0 {
            break;
        }
        shift += 5;
    }
    let negative = (acc & 1) == 1;
    let magnitude = acc >> 1;
    let signed = i64::try_from(magnitude).map_err(|_| SourceMapError::InvalidVlq {
        line,
        offset: start,
    })?;
    let result = if negative {
        signed.checked_neg().ok_or(SourceMapError::InvalidVlq {
            line,
            offset: start,
        })?
    } else {
        signed
    };
    Ok((result, pos))
}

const fn decode_base64_digit(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}
