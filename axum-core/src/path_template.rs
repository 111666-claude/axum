//! Shared path-template rules for the string → typed-path migration.
//!
//! This module is the single source of truth used by:
//!
//! - the compile-time `#[derive(TypedPath)]` macro (via [`PathTemplate::parse_typed`]),
//! - the runtime router when registering string templates (via [`PathTemplate::parse`]),
//! - URL generation (via [`encode_segment_value`] / [`encode_catch_all_value`] /
//!   [`PathTemplate::render`]), and
//! - request capture decoding (via [`decode_capture_value`]).
//!
//! The grammar mirrors the [`matchit`] router used by `axum::Router`:
//!
//! - static segments: `/users`
//! - captures: `/users/{id}` and affixed captures such as `/files/{name}.json`
//! - catch-alls: `/{*rest}` (must be the final segment)
//! - escaped braces: `{{` and `}}`
//!
//! On top of the grammar the module provides the migration machinery described by
//! the route-template migration: legacy `:param` / `*param` templates can be
//! converted to the current grammar, client template versions are negotiated with
//! an explicit degradation outcome for unknown versions, and a
//! [`MigrationSwitch`] implements validate-all-then-commit with runtime rollback
//! (no restart required).
//!
//! [`matchit`]: https://docs.rs/matchit

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, CONTROLS};

// The encode sets below are the canonical versions of the sets historically
// defined in `axum-extra::__private`. They are shared so that code generation
// and runtime URL rendering can never drift apart.
const FRAGMENT: &AsciiSet = &CONTROLS.add(b' ').add(b'"').add(b'<').add(b'>').add(b'`');
const PATH: &AsciiSet = &FRAGMENT.add(b'#').add(b'?').add(b'{').add(b'}');

/// Encode a value substituted into a single path segment.
///
/// Unlike a catch-all, a plain capture lives in exactly one `/`-delimited
/// segment, so `/` and `%` are percent-encoded. This is the same set the
/// `#[derive(TypedPath)]` display implementation has always used for ordinary
/// captures (`"foo bar"` → `foo%20bar`, `"a/b"` → `a%2Fb`).
pub const SEGMENT_ENCODE_SET: &AsciiSet = &PATH.add(b'/').add(b'%');

/// Encode a catch-all (`{*rest}`) value.
///
/// Catch-all captures span multiple `/`-delimited segments, so literal `/`
/// separators are preserved (e.g. `"a b/c"` → `a%20b/c`). Percent signs are
/// still encoded so the generated URL can be decoded back to the original
/// value. Using the segment set here used to turn every slash into `%2F`,
/// producing URLs whose wire shape differed from what the old string matcher
/// expected from a catch-all.
pub const CATCH_ALL_ENCODE_SET: &AsciiSet = &PATH.add(b'%');

/// Default request header carrying the client's route-template version.
///
/// New (typed-path) clients send `2`/`v2`; legacy string clients send `1`/`v1`.
/// Absent headers follow the committed [`MigrationMode`].
pub const DEFAULT_VERSION_HEADER: &str = "x-path-template-version";

/// Default response header used to signal an explicit degradation decision.
pub const DEFAULT_DEGRADATION_HEADER: &str = "x-path-template-degraded";

/// The kind of a path-template validation error.
///
/// Every variant carries enough information to locate the problem in the
/// offending template (see [`TemplateError`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateErrorKind {
    /// The template is empty.
    EmptyTemplate,
    /// The template does not start with `/`.
    MissingLeadingSlash,
    /// A `{` capture was never closed by a matching `}`.
    UnclosedCapture {
        /// The raw text after the opening brace, when available.
        capture: Option<String>,
    },
    /// A `}` appeared without a matching `{`.
    UnmatchedClosingBrace,
    /// `{}` contains an empty capture name.
    EmptyCaptureName,
    /// A capture name is not valid for the requested profile.
    InvalidCaptureName {
        /// The invalid name (without the catch-all `*` prefix).
        name: String,
        /// Human-readable reason.
        reason: String,
    },
    /// A catch-all written as `{*}` has no name.
    CatchAllEmptyName,
    /// A catch-all is not the final token of the path (for example
    /// `/{*rest}/foo` or `/files/{*rest}.txt`).
    CatchAllNotAtEnd {
        /// The catch-all name.
        capture: String,
    },
    /// More than one capture appears in a single `/`-delimited segment.
    MultipleCapturesInSegment {
        /// The zero-based index of the offending segment.
        segment: usize,
    },
    /// A legacy `:param` / `*param` template cannot be safely converted.
    UnsafeLegacyTemplate {
        /// The offending legacy token.
        syntax: String,
        /// Human-readable reason.
        reason: String,
    },
}

impl fmt::Display for TemplateErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyTemplate => f.write_str("path template is empty"),
            Self::MissingLeadingSlash => f.write_str("path template must start with `/`"),
            Self::UnclosedCapture { capture } => match capture {
                Some(name) => write!(f, "unclosed capture `{{{name}`"),
                None => f.write_str("unclosed capture: missing closing `}`"),
            },
            Self::UnmatchedClosingBrace => f.write_str("unmatched closing brace `}`"),
            Self::EmptyCaptureName => f.write_str("capture name must not be empty"),
            Self::InvalidCaptureName { name, reason } => {
                write!(f, "invalid capture name `{name}`: {reason}")
            }
            Self::CatchAllEmptyName => {
                f.write_str("catch-all capture must have a name (`{{*name}}`)")
            }
            Self::CatchAllNotAtEnd { capture } => {
                write!(
                    f,
                    "catch-all `{{*{capture}}}` must be the final segment of the path"
                )
            }
            Self::MultipleCapturesInSegment { segment } => {
                write!(f, "multiple captures in path segment {segment}; only one capture per segment is allowed")
            }
            Self::UnsafeLegacyTemplate { syntax, reason } => {
                write!(
                    f,
                    "legacy template token `{syntax}` cannot be safely migrated: {reason}"
                )
            }
        }
    }
}

/// A locatable path-template validation error.
///
/// The error keeps the original template string, a byte [`offset`](Self::offset)
/// into it, the zero-based path [`segment`](Self::segment) and the
/// [`capture`](Self::capture) name when applicable. Its [`Display`] includes all
/// of that information, so registration failures and migration reports point at
/// the exact offending capture instead of collapsing into a generic `404`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateError {
    template: String,
    kind: TemplateErrorKind,
    offset: usize,
    /// Zero-based ordinal of the path segment (first after the leading `/` is 0).
    segment: usize,
    capture: Option<String>,
}

impl TemplateError {
    /// Create a new template error.
    pub fn new(
        template: impl Into<String>,
        kind: TemplateErrorKind,
        offset: usize,
        segment: usize,
        capture: Option<String>,
    ) -> Self {
        Self {
            template: template.into(),
            kind,
            offset,
            segment,
            capture,
        }
    }

    /// The offending template exactly as supplied.
    #[must_use]
    pub fn template(&self) -> &str {
        &self.template
    }

    /// The structured error kind.
    #[must_use]
    pub fn kind(&self) -> &TemplateErrorKind {
        &self.kind
    }

    /// Byte offset of the problem in the template.
    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Zero-based ordinal of the path segment containing the problem; the
    /// first segment after the leading `/` is `0`.
    #[must_use]
    pub fn segment(&self) -> usize {
        self.segment
    }

    /// The capture name involved, if any (catch-all `*` prefix stripped).
    #[must_use]
    pub fn capture(&self) -> Option<&str> {
        self.capture.as_deref()
    }

    /// One-based `(line, column)` corresponding to [`offset`](Self::offset).
    #[must_use]
    pub fn line_col(&self) -> (usize, usize) {
        let mut line = 1usize;
        let mut col = 1usize;
        for (idx, ch) in self.template.char_indices() {
            if idx >= self.offset {
                break;
            }
            if ch == '\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
        }
        (line, col)
    }
}

impl fmt::Display for TemplateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (line, col) = self.line_col();
        write!(
            f,
            "invalid route template {:?} at byte offset {} (line {line}, column {col}, segment {})",
            self.template, self.offset, self.segment
        )?;
        if let Some(capture) = &self.capture {
            write!(f, ", capture `{capture}`")?;
        }
        write!(f, ": {}", self.kind)
    }
}

impl std::error::Error for TemplateError {}

/// The kind of a capture in a template.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CaptureKind {
    /// A regular `{name}` capture matching one path segment (with optional
    /// static prefix/suffix inside the segment).
    Segment,
    /// A `{*name}` catch-all capture matching the remainder of the path.
    CatchAll,
}

impl CaptureKind {
    /// Returns `true` for a catch-all capture.
    #[must_use]
    pub fn is_catch_all(self) -> bool {
        matches!(self, Self::CatchAll)
    }

    /// The lowercase name of the kind, used in diagnostics and headers.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Segment => "segment",
            Self::CatchAll => "catch-all",
        }
    }
}

/// A single parsed capture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capture {
    /// Capture name (the catch-all `*` marker is not part of the name).
    pub name: String,
    /// Whether this is a plain segment capture or a catch-all.
    pub kind: CaptureKind,
    /// Zero-based index of the `/`-delimited segment containing the capture.
    pub segment: usize,
    /// Byte offset of the opening `{`.
    pub start: usize,
    /// Byte offset immediately after the closing `}` (exclusive).
    pub end: usize,
}

/// Scan and validate a template into a [`PathTemplate`].
///
/// The scanner implements the matchit-compatible grammar described at the
/// module level while recording byte-accurate locations. Identifier validation
/// is a separate step ([`PathTemplate::validate_identifiers`]) so the runtime
/// matcher keeps accepting the broader string-route names.
fn parse_template(template: &str) -> Result<PathTemplate, TemplateError> {
    let bytes = template.as_bytes();

    if template.is_empty() {
        return Err(TemplateError::new(
            template,
            TemplateErrorKind::EmptyTemplate,
            0,
            0,
            None,
        ));
    }
    if bytes[0] != b'/' {
        return Err(TemplateError::new(
            template,
            TemplateErrorKind::MissingLeadingSlash,
            0,
            0,
            None,
        ));
    }

    let mut captures = Vec::new();
    let mut segment = 0usize;
    let mut captures_in_segment = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];

        if b == b'/' {
            // The leading `/` starts the first path segment rather than ending
            // one; count only subsequent separators so `/users/{id}` reports
            // the capture in segment `1` (`users` is segment `0`).
            if i > 0 {
                segment += 1;
            }
            captures_in_segment = 0;
            i += 1;
            continue;
        }

        // Doubled brackets are escaped literals (`{{` / `}}`).
        if (b == b'{' || b == b'}') && i + 1 < bytes.len() && bytes[i + 1] == b {
            i += 2;
            continue;
        }

        if b == b'}' {
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::UnmatchedClosingBrace,
                i,
                segment,
                None,
            ));
        }

        if b != b'{' {
            i += 1;
            continue;
        }

        // A capture starts at `i`; find its first closing brace.
        let start = i;
        let mut close = None;
        let mut j = i + 1;
        while j < bytes.len() {
            if bytes[j] == b'}' {
                close = Some(j);
                break;
            }
            j += 1;
        }
        let Some(close) = close else {
            let raw_name = template[i + 1..].to_owned();
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::UnclosedCapture {
                    capture: Some(raw_name.clone()),
                },
                start,
                segment,
                Some(raw_name),
            ));
        };

        let inner = &template[i + 1..close];
        if inner.is_empty() {
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::EmptyCaptureName,
                start,
                segment,
                None,
            ));
        }

        let (kind, name) = match inner.strip_prefix('*') {
            Some(rest) => (CaptureKind::CatchAll, rest),
            None => (CaptureKind::Segment, inner),
        };

        if name.is_empty() {
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::CatchAllEmptyName,
                start,
                segment,
                Some("*".to_owned()),
            ));
        }

        // Matchit rejects `*` and `/` inside a capture name.
        if name.contains('*') || name.contains('/') {
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::InvalidCaptureName {
                    name: name.to_owned(),
                    reason: "capture names must not contain `*` or `/`".to_owned(),
                },
                start,
                segment,
                Some(name.to_owned()),
            ));
        }

        captures_in_segment += 1;
        if captures_in_segment > 1 {
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::MultipleCapturesInSegment { segment },
                start,
                segment,
                Some(name.to_owned()),
            ));
        }

        // A catch-all must consume the remainder of the template. This covers
        // both a following segment (`/{*rest}/foo`) and a static suffix
        // (`/files/{*rest}.txt`).
        if kind == CaptureKind::CatchAll && close + 1 != bytes.len() {
            return Err(TemplateError::new(
                template,
                TemplateErrorKind::CatchAllNotAtEnd {
                    capture: name.to_owned(),
                },
                start,
                segment,
                Some(name.to_owned()),
            ));
        }

        captures.push(Capture {
            name: name.to_owned(),
            kind,
            segment,
            start,
            end: close + 1,
        });

        i = close + 1;
    }

    Ok(PathTemplate {
        raw: template.to_owned(),
        captures,
    })
}

/// A parsed and validated route template.
///
/// Construct with [`PathTemplate::parse`] for the matcher-compatible grammar
/// (used by string routes) or [`PathTemplate::parse_typed`] to additionally
/// require Rust-identifier capture names (used by the `TypedPath` derive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathTemplate {
    raw: String,
    captures: Vec<Capture>,
}

impl PathTemplate {
    /// Parse and validate a template using the matcher-compatible grammar.
    ///
    /// This is the same rule the runtime router relies on before handing the
    /// template to `matchit`. Capture names may contain any bytes except `*`
    /// and `/`, matching `matchit`'s own requirements (string routes may use
    /// names such as `{user-id}`).
    pub fn parse(template: &str) -> Result<Self, TemplateError> {
        parse_template(template)
    }

    /// Parse a template and additionally require every capture name to be a
    /// valid Rust identifier.
    ///
    /// This is the compile-time rule used by `#[derive(TypedPath)]`, whose
    /// fields are addressed by capture name.
    pub fn parse_typed(template: &str) -> Result<Self, TemplateError> {
        let parsed = parse_template(template)?;
        parsed.validate_identifiers()?;
        Ok(parsed)
    }

    /// The original template string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// The parsed captures in source order.
    #[must_use]
    pub fn captures(&self) -> &[Capture] {
        &self.captures
    }

    /// The capture names in source order.
    pub fn capture_names(&self) -> impl Iterator<Item = &str> {
        self.captures.iter().map(|c| c.name.as_str())
    }

    /// Look up a capture by name.
    #[must_use]
    pub fn capture(&self, name: &str) -> Option<&Capture> {
        self.captures.iter().find(|c| c.name == name)
    }

    /// Check that every capture name is a valid Rust identifier.
    pub fn validate_identifiers(&self) -> Result<(), TemplateError> {
        for capture in &self.captures {
            if !is_rust_identifier(&capture.name) {
                return Err(TemplateError::new(
                    &self.raw,
                    TemplateErrorKind::InvalidCaptureName {
                        name: capture.name.clone(),
                        reason: "expected a Rust identifier".to_owned(),
                    },
                    capture.start,
                    capture.segment,
                    Some(capture.name.clone()),
                ));
            }
        }
        Ok(())
    }

    /// Render the template with the given `(name, value)` pairs, applying the
    /// shared encoding semantics.
    ///
    /// Every capture must have a value. Static `{{` / `}}` escapes are
    /// unescaped, matching the generated `Display` of `#[derive(TypedPath)]`.
    pub fn render(&self, values: &[(&str, &str)]) -> Result<String, RenderError> {
        render_template_inner(self, values)
    }
}

/// Error returned by [`PathTemplate::render`] / [`render_template`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenderError {
    /// The template itself is invalid.
    Template(TemplateError),
    /// A capture has no supplied value.
    MissingValue {
        /// The name of the missing capture.
        capture: String,
    },
}

impl fmt::Display for RenderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Template(err) => err.fmt(f),
            Self::MissingValue { capture } => {
                write!(f, "no value supplied for path capture `{capture}`")
            }
        }
    }
}

impl std::error::Error for RenderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Template(err) => Some(err),
            Self::MissingValue { .. } => None,
        }
    }
}

/// Encode a capture value according to its kind, using the shared encode sets.
#[must_use]
pub fn encode_capture(kind: CaptureKind, value: &str) -> String {
    match kind {
        CaptureKind::Segment => encode_segment_value(value),
        CaptureKind::CatchAll => encode_catch_all_value(value),
    }
}

/// Percent-encode a plain segment value with [`SEGMENT_ENCODE_SET`].
#[must_use]
pub fn encode_segment_value(value: &str) -> String {
    utf8_percent_encode(value, SEGMENT_ENCODE_SET).to_string()
}

/// Percent-encode a catch-all value with [`CATCH_ALL_ENCODE_SET`], preserving
/// `/` separators.
#[must_use]
pub fn encode_catch_all_value(value: &str) -> String {
    utf8_percent_encode(value, CATCH_ALL_ENCODE_SET).to_string()
}

/// Error returned when a request capture is not valid percent-encoded UTF-8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureDecodeError {
    /// The raw (still percent-encoded) capture value.
    pub raw: String,
    /// Byte offset in the decoded output where UTF-8 decoding failed.
    pub valid_up_to: usize,
}

impl fmt::Display for CaptureDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "path capture value {:?} is not valid percent-encoded UTF-8 (failure at byte {})",
            self.raw, self.valid_up_to
        )
    }
}

impl std::error::Error for CaptureDecodeError {}

/// Percent-decode a request capture and validate UTF-8.
///
/// This is the decode-side counterpart of [`encode_capture`]: a value produced
/// by the shared encoder decodes back to the original string.
pub fn decode_capture_value(raw: &str) -> Result<String, CaptureDecodeError> {
    match percent_decode_str(raw).decode_utf8() {
        Ok(decoded) => Ok(decoded.into_owned()),
        Err(err) => Err(CaptureDecodeError {
            raw: raw.to_owned(),
            valid_up_to: err.valid_up_to(),
        }),
    }
}

/// Render a template string with `(name, value)` pairs using the shared rules.
///
/// See [`PathTemplate::render`].
pub fn render_template(template: &str, values: &[(&str, &str)]) -> Result<String, RenderError> {
    let parsed = PathTemplate::parse(template).map_err(RenderError::Template)?;
    render_template_inner(&parsed, values)
}

fn render_template_inner(
    parsed: &PathTemplate,
    values: &[(&str, &str)],
) -> Result<String, RenderError> {
    let mut by_name: HashMap<&str, &str> = HashMap::with_capacity(values.len());
    for (name, value) in values {
        by_name.insert(*name, *value);
    }

    let raw = parsed.as_str();
    let mut out = String::with_capacity(raw.len());
    let mut cursor = 0usize;

    for capture in &parsed.captures {
        push_unescaped_static(&mut out, &raw[cursor..capture.start]);
        let value = by_name.get(capture.name.as_str()).copied().ok_or_else(|| {
            RenderError::MissingValue {
                capture: capture.name.clone(),
            }
        })?;
        out.push_str(&encode_capture(capture.kind, value));
        cursor = capture.end;
    }
    push_unescaped_static(&mut out, &raw[cursor..]);

    Ok(out)
}

/// Append static template text, resolving the `{{` / `}}` escapes.
fn push_unescaped_static(out: &mut String, text: &str) {
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if (ch == '{' || ch == '}') && chars.peek() == Some(&ch) {
            // A doubled bracket is an escaped literal bracket; consume the pair
            // and emit a single one.
            chars.next();
            out.push(ch);
        } else {
            out.push(ch);
        }
    }
}

/// Convert a legacy string template (`/users/:id`, `/files/*rest`) to the
/// current `{...}` grammar.
///
/// Templates already in the current grammar are returned unchanged (the
/// conversion is idempotent). Forms that cannot be converted safely — empty
/// names, non-identifier names, or a legacy catch-all not at the end — return
/// a [`TemplateError`]; callers must treat that as an explicit degradation
/// rather than registering a half-converted route.
pub fn convert_legacy_template(input: &str) -> Result<String, TemplateError> {
    if input.is_empty() {
        return Err(TemplateError::new(
            input,
            TemplateErrorKind::EmptyTemplate,
            0,
            0,
            None,
        ));
    }
    if !input.starts_with('/') {
        return Err(TemplateError::new(
            input,
            TemplateErrorKind::MissingLeadingSlash,
            0,
            0,
            None,
        ));
    }

    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    let mut segment = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if b == b'/' {
            if i > 0 {
                segment += 1;
            }
            out.push('/');
            i += 1;
            continue;
        }

        // A legacy parameter marker must be the first byte of a segment, i.e.
        // immediately follow a `/` (the template always starts with `/`).
        let at_segment_start = i > 0 && bytes[i - 1] == b'/';
        if at_segment_start && (b == b':' || b == b'*') {
            let marker = b as char;
            let token_start = i;
            let name_start = i + 1;
            let mut j = name_start;
            while j < bytes.len() && bytes[j] != b'/' {
                j += 1;
            }
            let name = &input[name_start..j];

            if name.is_empty() {
                return Err(TemplateError::new(
                    input,
                    TemplateErrorKind::UnsafeLegacyTemplate {
                        syntax: marker.to_string(),
                        reason: "legacy parameter has no name".to_owned(),
                    },
                    token_start,
                    segment,
                    None,
                ));
            }
            if !is_rust_identifier(name) {
                return Err(TemplateError::new(
                    input,
                    TemplateErrorKind::UnsafeLegacyTemplate {
                        syntax: format!("{marker}{name}"),
                        reason: "parameter name must be a Rust identifier".to_owned(),
                    },
                    token_start,
                    segment,
                    Some(name.to_owned()),
                ));
            }
            if marker == '*' && j != bytes.len() {
                return Err(TemplateError::new(
                    input,
                    TemplateErrorKind::UnsafeLegacyTemplate {
                        syntax: format!("*{name}"),
                        reason: "legacy catch-all must be the final segment".to_owned(),
                    },
                    token_start,
                    segment,
                    Some(name.to_owned()),
                ));
            }

            out.push('{');
            if marker == '*' {
                out.push('*');
            }
            out.push_str(name);
            out.push('}');
            i = j;
            continue;
        }

        // Copy UTF-8 bytes through as chars (brackets and markers are ASCII).
        let ch = input[i..].chars().next().expect("valid utf-8");
        out.push(ch);
        i += ch.len_utf8();
    }

    // The converted template must satisfy the shared canonical grammar.
    PathTemplate::parse(&out)?;
    Ok(out)
}

/// Whether `name` is a valid Rust identifier (lexical rule used by the derive
/// macro and the legacy converter).
#[must_use]
pub fn is_rust_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Client template version negotiated during the migration window.
///
/// New typed-path clients identify themselves as [`ClientTemplateVersion::TypedV2`];
/// legacy string clients as [`ClientTemplateVersion::LegacyV1`]. Anything else
/// is [`ClientTemplateVersion::Unknown`] and must take the explicit degradation
/// path (route to the legacy stack with a signal), never a silent guess.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientTemplateVersion {
    /// Legacy string-template client (v1).
    LegacyV1,
    /// New typed-path client (v2).
    TypedV2,
    /// Missing or unrecognized version marker → explicit degradation.
    Unknown,
}

impl ClientTemplateVersion {
    /// Parse a version header value using the common spellings.
    #[must_use]
    pub fn parse_header(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "1" | "v1" | "legacy" | "legacy-v1" | "string" | "string-template" => Self::LegacyV1,
            "2" | "v2" | "typed" | "typed-v2" | "typed-path" => Self::TypedV2,
            _ => Self::Unknown,
        }
    }

    /// The canonical header value for this version.
    #[must_use]
    pub fn as_header_value(self) -> &'static str {
        match self {
            Self::LegacyV1 => "v1",
            Self::TypedV2 => "v2",
            Self::Unknown => "unknown",
        }
    }
}

/// Why a request was explicitly degraded to the legacy stack.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DegradationReason {
    /// The client sent a version marker we do not recognize.
    UnknownClientVersion,
    /// A legacy template/data record could not be converted safely.
    UnconvertibleTemplate,
    /// The new template set failed full validation.
    ValidationFailed,
}

impl DegradationReason {
    /// Stable machine-readable token used in the degradation header/metrics.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownClientVersion => "unknown-client-version",
            Self::UnconvertibleTemplate => "unconvertible-template",
            Self::ValidationFailed => "template-validation-failed",
        }
    }
}

/// The active default routing mode during a migration window.
///
/// The mode only governs clients that do not present an explicit version;
/// versioned clients are always routed to their matching stack and unknown
/// versions always degrade to legacy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum MigrationMode {
    /// Only the legacy string-template stack serves unversioned traffic.
    #[default]
    LegacyOnly,
    /// Both stacks are live; unversioned traffic stays on legacy until the
    /// typed set is validated and committed.
    DualStack,
    /// The typed stack is the default for unversioned traffic (the migration
    /// has been committed). Explicit v1 clients still reach legacy.
    TypedDefault,
}

impl MigrationMode {
    /// Whether unversioned clients are served by the typed stack.
    #[must_use]
    pub fn defaults_to_typed(self) -> bool {
        matches!(self, Self::TypedDefault)
    }
}

/// Result of validating a complete candidate template set before commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValidationReport {
    /// Number of templates checked.
    pub checked: usize,
    /// Every validation error found (empty means the set is safe to commit).
    pub errors: Vec<TemplateError>,
}

impl ValidationReport {
    /// Record the outcome of validating one template.
    pub fn push(&mut self, result: Result<(), TemplateError>) {
        self.checked += 1;
        if let Err(error) = result {
            self.errors.push(error);
        }
    }

    /// Returns `true` iff every template in the set validated.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Validate a set of template strings with the shared grammar.
pub fn validate_templates<'a, I>(templates: I) -> ValidationReport
where
    I: IntoIterator<Item = &'a str>,
{
    let mut report = ValidationReport::default();
    for template in templates {
        report.push(PathTemplate::parse(template).map(|_| ()));
    }
    report
}

/// Error returned when a migration commit is rejected because validation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationCommitError {
    /// The candidate set had validation errors; nothing was switched.
    ValidationFailed(Vec<TemplateError>),
}

impl fmt::Display for MigrationCommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ValidationFailed(errors) => {
                write!(
                    f,
                    "refusing to switch default route path: {} template(s) failed validation",
                    errors.len()
                )
            }
        }
    }
}

impl std::error::Error for MigrationCommitError {}

/// Immutable-ish snapshot of the migration switch state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationSnapshot {
    /// Current mode.
    pub mode: MigrationMode,
    /// Monotonic revision, bumped on every commit/rollback/mode change.
    pub revision: u64,
    /// Number of explicit degradation decisions recorded.
    pub degradation_count: u64,
}

#[derive(Debug)]
struct SwitchState {
    mode: MigrationMode,
    revision: u64,
    /// The mode to return to on rollback (the mode before the last commit).
    previous: MigrationMode,
}

/// Thread-safe, runtime-switchable migration state.
///
/// The switch is designed for the migration workflow:
///
/// 1. Build and validate the complete new template/route set
///    ([`validate_templates`] / [`ValidationReport`]).
/// 2. Call [`MigrationSwitch::commit_typed_default`] with the report. A failed
///    report is rejected atomically — the default stays on legacy.
/// 3. If anything goes wrong, call [`MigrationSwitch::rollback`] at runtime;
///    the switch flips immediately for all subsequent requests with no restart.
///
/// Cloning the handle shares the same underlying state (it is internally
/// `Arc`-free here because [`crate::path_template`] is a core module; callers
/// wrap it in `Arc` when sharing across services).
#[derive(Debug)]
pub struct MigrationSwitch {
    state: RwLock<SwitchState>,
    degradations: AtomicU64,
}

impl MigrationSwitch {
    /// Create a switch starting in `mode`.
    #[must_use]
    pub fn new(mode: MigrationMode) -> Self {
        Self {
            state: RwLock::new(SwitchState {
                mode,
                revision: 0,
                previous: mode,
            }),
            degradations: AtomicU64::new(0),
        }
    }

    /// Current migration mode.
    #[must_use]
    pub fn mode(&self) -> MigrationMode {
        self.state
            .read()
            .expect("migration switch lock poisoned")
            .mode
    }

    /// Current revision.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.state
            .read()
            .expect("migration switch lock poisoned")
            .revision
    }

    /// A point-in-time snapshot.
    #[must_use]
    pub fn snapshot(&self) -> MigrationSnapshot {
        let state = self.state.read().expect("migration switch lock poisoned");
        MigrationSnapshot {
            mode: state.mode,
            revision: state.revision,
            degradation_count: self.degradations.load(Ordering::Relaxed),
        }
    }

    /// Atomically commit the typed stack as the default.
    ///
    /// The commit only happens when `report` is valid; otherwise
    /// [`MigrationCommitError::ValidationFailed`] is returned and the state is
    /// untouched. On success the revision is bumped and the previous mode is
    /// remembered for [`Self::rollback`].
    pub fn commit_typed_default(
        &self,
        report: &ValidationReport,
    ) -> Result<u64, MigrationCommitError> {
        if !report.is_valid() {
            return Err(MigrationCommitError::ValidationFailed(
                report.errors.clone(),
            ));
        }
        let mut state = self.state.write().expect("migration switch lock poisoned");
        if state.mode != MigrationMode::TypedDefault {
            state.previous = state.mode;
        }
        state.mode = MigrationMode::TypedDefault;
        state.revision += 1;
        Ok(state.revision)
    }

    /// Roll the default back to the mode before the last commit (or the
    /// initial mode). This takes effect immediately for new requests.
    pub fn rollback(&self) -> MigrationMode {
        let mut state = self.state.write().expect("migration switch lock poisoned");
        state.mode = state.previous;
        state.revision += 1;
        state.mode
    }

    /// Explicitly set the mode at runtime (used by operational kill switches).
    ///
    /// Unlike [`Self::rollback`], this does not remember a previous mode.
    pub fn set_mode(&self, mode: MigrationMode) -> u64 {
        let mut state = self.state.write().expect("migration switch lock poisoned");
        state.mode = mode;
        state.revision += 1;
        state.revision
    }

    /// Record one explicit degradation decision and return the new count.
    pub fn record_degradation(&self) -> u64 {
        self.degradations.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Number of degradation decisions recorded.
    #[must_use]
    pub fn degradation_count(&self) -> u64 {
        self.degradations.load(Ordering::Relaxed)
    }
}

impl Default for MigrationSwitch {
    fn default() -> Self {
        Self::new(MigrationMode::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_templates() {
        assert_eq!(PathTemplate::parse("/").unwrap().captures().len(), 0);
        assert_eq!(PathTemplate::parse("/users").unwrap().as_str(), "/users");

        let t = PathTemplate::parse("/users/{id}").unwrap();
        assert_eq!(t.captures().len(), 1);
        assert_eq!(t.captures()[0].name, "id");
        assert_eq!(t.captures()[0].kind, CaptureKind::Segment);
        assert_eq!(t.captures()[0].segment, 1);
        assert_eq!(t.captures()[0].start, 7);
        assert_eq!(t.captures()[0].end, 11); // "{id}" is 4 bytes, 7..=11

        let t = PathTemplate::parse("/files/{name}.json").unwrap();
        assert_eq!(t.captures()[0].name, "name");
        assert_eq!(t.captures()[0].kind, CaptureKind::Segment);

        let t = PathTemplate::parse("/{*rest}").unwrap();
        assert_eq!(t.captures()[0].name, "rest");
        assert_eq!(t.captures()[0].kind, CaptureKind::CatchAll);
        assert!(t.captures()[0].kind.is_catch_all());

        // Escaped braces are not captures.
        let t = PathTemplate::parse("/{{escaped}}/{id}").unwrap();
        assert_eq!(t.captures().len(), 1);
        assert_eq!(t.captures()[0].name, "id");
    }

    #[test]
    fn rejects_locatable_errors() {
        let err = PathTemplate::parse("").unwrap_err();
        assert_eq!(err.kind(), &TemplateErrorKind::EmptyTemplate);
        assert_eq!(err.offset(), 0);

        let err = PathTemplate::parse("{foo}").unwrap_err();
        assert_eq!(err.kind(), &TemplateErrorKind::MissingLeadingSlash);

        let err = PathTemplate::parse("/users/{id").unwrap_err();
        assert!(matches!(
            err.kind(),
            TemplateErrorKind::UnclosedCapture { .. }
        ));
        assert_eq!(err.offset(), 7);
        assert!(err.to_string().contains("byte offset 7"));
        assert!(err.to_string().contains("segment 1"));
        assert_eq!(err.capture(), Some("id"));

        let err = PathTemplate::parse("/users/{").unwrap_err();
        assert!(matches!(
            err.kind(),
            TemplateErrorKind::UnclosedCapture { .. }
        ));

        let err = PathTemplate::parse("/users/}").unwrap_err();
        assert_eq!(err.kind(), &TemplateErrorKind::UnmatchedClosingBrace);
        assert_eq!(err.offset(), 7);

        let err = PathTemplate::parse("/users/{}").unwrap_err();
        assert_eq!(err.kind(), &TemplateErrorKind::EmptyCaptureName);

        let err = PathTemplate::parse("/{*}").unwrap_err();
        assert_eq!(err.kind(), &TemplateErrorKind::CatchAllEmptyName);

        let err = PathTemplate::parse("/{*rest}/foo").unwrap_err();
        assert!(matches!(
            err.kind(),
            TemplateErrorKind::CatchAllNotAtEnd { .. }
        ));
        assert_eq!(err.capture(), Some("rest"));

        let err = PathTemplate::parse("/files/{*rest}.txt").unwrap_err();
        assert!(matches!(
            err.kind(),
            TemplateErrorKind::CatchAllNotAtEnd { .. }
        ));

        let err = PathTemplate::parse("/user-{first}-{last}").unwrap_err();
        assert_eq!(
            err.kind(),
            &TemplateErrorKind::MultipleCapturesInSegment { segment: 0 }
        );

        let parsed = PathTemplate::parse("/users/{user-id}");
        // Matcher grammar accepts hyphenated names (matchit does too).
        assert!(parsed.is_ok());
        // Typed profile rejects them as Rust identifiers.
        let err = PathTemplate::parse_typed("/users/{user-id}").unwrap_err();
        assert!(matches!(
            err.kind(),
            TemplateErrorKind::InvalidCaptureName { .. }
        ));
        assert_eq!(err.capture(), Some("user-id"));

        for bad in ["{123}", "{user_id }", "{user-id}"] {
            assert!(PathTemplate::parse_typed(&format!("/users/{bad}")).is_err());
        }
        assert!(PathTemplate::parse_typed("/users/{user_id}").is_ok());
        assert!(PathTemplate::parse_typed("/users/{_private}").is_ok());
    }

    #[test]
    fn encoding_has_segment_and_catch_all_semantics() {
        assert_eq!(encode_segment_value("foo bar"), "foo%20bar");
        assert_eq!(encode_segment_value("a/b"), "a%2Fb");
        assert_eq!(encode_segment_value("100%"), "100%25");
        assert_eq!(encode_segment_value("a?b#c"), "a%3Fb%23c");

        // Catch-all preserves slash separators but encodes spaces and percents.
        assert_eq!(encode_catch_all_value("a b/c"), "a%20b/c");
        assert_eq!(encode_catch_all_value("a%b/c"), "a%25b/c");
        assert_eq!(encode_catch_all_value("x?y"), "x%3Fy");

        // Shared encode/decode symmetry.
        for value in ["simple", "foo bar", "a/b/c", "100%", "ümlaut", "a?b#c"] {
            let encoded_seg = encode_segment_value(value);
            assert_eq!(decode_capture_value(&encoded_seg).unwrap(), value);
            let encoded_catch = encode_catch_all_value(value);
            assert_eq!(decode_capture_value(&encoded_catch).unwrap(), value);
        }

        let bad = decode_capture_value("%ff").unwrap_err();
        assert_eq!(bad.raw, "%ff");
    }

    #[test]
    fn render_matches_generated_display_semantics() {
        let rendered = render_template("/users/{id}", &[("id", "foo bar")]).unwrap();
        assert_eq!(rendered, "/users/foo%20bar");

        let rendered = render_template("/files/{name}.json", &[("name", "report final")]).unwrap();
        assert_eq!(rendered, "/files/report%20final.json");

        let rendered = render_template("/{*rest}", &[("rest", "a b/c")]).unwrap();
        assert_eq!(rendered, "/a%20b/c");

        // Escaped braces resolve to literal braces, like the derive Display.
        let rendered = render_template("/{{escaped_capture}}/{id}", &[("id", "7")]).unwrap();
        assert_eq!(rendered, "/{escaped_capture}/7");

        let err = render_template("/users/{id}", &[]).unwrap_err();
        assert!(matches!(err, RenderError::MissingValue { .. }));

        let err = render_template("nope", &[]).unwrap_err();
        assert!(matches!(err, RenderError::Template(_)));
    }

    #[test]
    fn legacy_conversion_is_safe_and_idempotent() {
        assert_eq!(
            convert_legacy_template("/users/:id").unwrap(),
            "/users/{id}"
        );
        assert_eq!(
            convert_legacy_template("/users/:user_id/teams/:team_id").unwrap(),
            "/users/{user_id}/teams/{team_id}"
        );
        assert_eq!(
            convert_legacy_template("/files/*rest").unwrap(),
            "/files/{*rest}"
        );
        // Already-current templates are preserved.
        assert_eq!(
            convert_legacy_template("/users/{id}").unwrap(),
            "/users/{id}"
        );
        assert_eq!(convert_legacy_template("/{*rest}").unwrap(), "/{*rest}");
        // Conversion is idempotent.
        let once = convert_legacy_template("/users/:id").unwrap();
        assert_eq!(convert_legacy_template(&once).unwrap(), once);

        // Unsafe forms produce explicit errors.
        assert!(convert_legacy_template("/files/*rest/x").is_err());
        assert!(convert_legacy_template("/users/:user-id").is_err());
        assert!(convert_legacy_template("/users/:").is_err());
        assert!(convert_legacy_template("").is_err());
    }

    #[test]
    fn version_negotiation() {
        assert_eq!(
            ClientTemplateVersion::parse_header("1"),
            ClientTemplateVersion::LegacyV1
        );
        assert_eq!(
            ClientTemplateVersion::parse_header("v1"),
            ClientTemplateVersion::LegacyV1
        );
        assert_eq!(
            ClientTemplateVersion::parse_header("LEGACY"),
            ClientTemplateVersion::LegacyV1
        );
        assert_eq!(
            ClientTemplateVersion::parse_header("2"),
            ClientTemplateVersion::TypedV2
        );
        assert_eq!(
            ClientTemplateVersion::parse_header("V2"),
            ClientTemplateVersion::TypedV2
        );
        assert_eq!(
            ClientTemplateVersion::parse_header("typed-path"),
            ClientTemplateVersion::TypedV2
        );
        assert_eq!(
            ClientTemplateVersion::parse_header("3"),
            ClientTemplateVersion::Unknown
        );
        assert_eq!(
            ClientTemplateVersion::parse_header(""),
            ClientTemplateVersion::Unknown
        );
        assert_eq!(
            DegradationReason::UnknownClientVersion.as_str(),
            "unknown-client-version"
        );
    }

    #[test]
    fn switch_requires_valid_report_for_commit_and_rolls_back_at_runtime() {
        let switch = MigrationSwitch::new(MigrationMode::DualStack);
        assert_eq!(switch.mode(), MigrationMode::DualStack);
        assert_eq!(switch.revision(), 0);

        let mut bad = ValidationReport::default();
        bad.push(PathTemplate::parse("/users/{bad").map(|_| ()));
        assert!(!bad.is_valid());
        let err = switch.commit_typed_default(&bad).unwrap_err();
        assert!(matches!(err, MigrationCommitError::ValidationFailed(_)));
        // Nothing switched.
        assert_eq!(switch.mode(), MigrationMode::DualStack);
        assert_eq!(switch.revision(), 0);

        let good = validate_templates(["/users/{id}", "/{*rest}"]);
        assert!(good.is_valid());
        let rev = switch.commit_typed_default(&good).unwrap();
        assert_eq!(rev, 1);
        assert_eq!(switch.mode(), MigrationMode::TypedDefault);

        // Runtime rollback restores DualStack immediately, no restart.
        let rolled = switch.rollback();
        assert_eq!(rolled, MigrationMode::DualStack);
        assert_eq!(switch.mode(), MigrationMode::DualStack);
        assert_eq!(switch.revision(), 2);

        assert_eq!(switch.record_degradation(), 1);
        assert_eq!(switch.record_degradation(), 2);
        assert_eq!(switch.degradation_count(), 2);
        let snap = switch.snapshot();
        assert_eq!(snap.mode, MigrationMode::DualStack);
        assert_eq!(snap.revision, 2);
        assert_eq!(snap.degradation_count, 2);

        // Operational kill switch.
        let rev = switch.set_mode(MigrationMode::LegacyOnly);
        assert_eq!(switch.mode(), MigrationMode::LegacyOnly);
        assert_eq!(rev, 3);
    }
}
