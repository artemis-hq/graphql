//! Lightweight, dependency-free TOML reader for `[package.metadata.artemis] schema`.

/// Prefix of every `[package.metadata.artemis]` diagnostic.
const CONFIG_ERR: &str = "[package.metadata.artemis] schema";

/// Full dotted key path of the `schema` setting (table path + key path).
const SCHEMA_KEY_PATH: [&str; 4] = ["package", "metadata", "artemis", "schema"];

/// Skip ASCII horizontal whitespace (`' '` and `'\t'`).
fn skip_hws(s: &str) -> &str {
    s.trim_start_matches([' ', '\t'])
}

/// Skip whitespace (including newlines) and `# ...` comments.
fn skip_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start_matches([' ', '\t', '\n', '\r']);
        if let Some(comment) = s.strip_prefix('#') {
            s = skip_line(comment);
        } else {
            return s;
        }
    }
}

/// Everything after the next `\n` (or `""` on the last line).
fn skip_line(s: &str) -> &str {
    s.find('\n').map_or("", |nl| &s[nl + 1..])
}

/// Ensure nothing except horizontal whitespace or a `#` comment follows a
/// parsed value on the same line.
fn check_line_trailer(rest: &str) -> Result<(), String> {
    let line = rest.split(['\n', '\r']).next().unwrap_or(rest);
    let trailer = skip_hws(line);
    if trailer.is_empty() || trailer.starts_with('#') {
        Ok(())
    } else {
        Err(format!(
            "{CONFIG_ERR} has unexpected trailing token `{}`",
            trailer.trim_end()
        ))
    }
}

/// Read `N` hex digits of a `\u` / `\U` escape as a Unicode scalar value.
fn parse_unicode_escape<const N: usize>(
    chars: &mut std::str::CharIndices<'_>,
) -> Result<char, String> {
    let mut code = 0u32;
    for _ in 0..N {
        let digit = chars
            .next()
            .and_then(|(_, c)| c.to_digit(16))
            .ok_or_else(|| format!("{CONFIG_ERR} has an invalid unicode escape"))?;
        code = code * 16 + digit;
    }
    char::from_u32(code).ok_or_else(|| format!("{CONFIG_ERR} has an invalid unicode escape"))
}

/// Parse a single-line TOML basic string whose opening `"` the caller has
/// already consumed (`body` starts right after it). Returns the unescaped
/// value and the input after the closing `"`.
fn parse_basic_string(body: &str) -> Result<(String, &str), String> {
    if body.starts_with("\"\"") {
        return Err(format!(
            "{CONFIG_ERR} does not support multi-line strings (`\"\"\"`)"
        ));
    }
    let unterminated = || format!("{CONFIG_ERR} has an unterminated string");
    let mut out = String::new();
    let mut chars = body.char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '"' => return Ok((out, &body[idx + 1..])),
            '\\' => match chars.next().map(|(_, c)| c) {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('b') => out.push('\u{8}'),
                Some('f') => out.push('\u{c}'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('u') => out.push(parse_unicode_escape::<4>(&mut chars)?),
                Some('U') => out.push(parse_unicode_escape::<8>(&mut chars)?),
                Some(other) => {
                    return Err(format!(
                        "{CONFIG_ERR} has unsupported escape sequence `\\{other}`"
                    ));
                }
                None => return Err(unterminated()),
            },
            '\n' | '\r' => return Err(unterminated()),
            c => out.push(c),
        }
    }
    Err(unterminated())
}

/// Parse a single-line TOML literal string whose opening `'` the caller has
/// already consumed (`body` starts right after it).
fn parse_literal_string(body: &str) -> Result<(String, &str), String> {
    if body.starts_with("''") {
        return Err(format!(
            "{CONFIG_ERR} does not support multi-line literal strings (`'''`)"
        ));
    }
    for (idx, ch) in body.char_indices() {
        match ch {
            '\'' => return Ok((body[..idx].to_owned(), &body[idx + 1..])),
            '\n' | '\r' => break,
            _ => {}
        }
    }
    Err(format!("{CONFIG_ERR} has an unterminated literal string"))
}

/// A schema path must name something: `""` would resolve to the crate root
/// and recursively pull in every `.graphql` file under it (`target/`
/// included).
fn non_empty_path(path: String) -> Result<String, String> {
    if path.is_empty() {
        Err(format!("{CONFIG_ERR} paths must not be empty strings"))
    } else {
        Ok(path)
    }
}

/// Explicit state of the TOML string-array parser for `[package.metadata.artemis] schema`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayParseState {
    /// Before the first element: expects a string or `]`.
    Start,
    /// After a `,`: expects another string or `]` (trailing comma).
    ExpectElemOrClose,
    /// After a string element: expects `,` or `]`.
    ExpectCommaOrClose,
}

/// Next token class observed by the TOML string-array parser after skipping
/// whitespace and `#` comments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayToken {
    Eof,
    CloseBracket,
    Comma,
    BasicString,
    LiteralString,
    Other,
}

/// Pure transition action for the TOML string-array parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayStep {
    Finish,
    ConsumeComma(ArrayParseState),
    ParseBasicString(ArrayParseState),
    ParseLiteralString(ArrayParseState),
    ErrUnterminated,
    ErrUnexpectedComma,
    ErrMissingComma,
    ErrNonStringElement,
}

#[deny(clippy::wildcard_enum_match_arm)]
const fn array_parse_transition(state: ArrayParseState, token: ArrayToken) -> ArrayStep {
    match state {
        ArrayParseState::Start | ArrayParseState::ExpectElemOrClose => match token {
            ArrayToken::Eof => ArrayStep::ErrUnterminated,
            ArrayToken::CloseBracket => ArrayStep::Finish,
            ArrayToken::Comma => ArrayStep::ErrUnexpectedComma,
            ArrayToken::BasicString => {
                ArrayStep::ParseBasicString(ArrayParseState::ExpectCommaOrClose)
            }
            ArrayToken::LiteralString => {
                ArrayStep::ParseLiteralString(ArrayParseState::ExpectCommaOrClose)
            }
            ArrayToken::Other => ArrayStep::ErrNonStringElement,
        },
        ArrayParseState::ExpectCommaOrClose => match token {
            ArrayToken::Eof => ArrayStep::ErrUnterminated,
            ArrayToken::CloseBracket => ArrayStep::Finish,
            ArrayToken::Comma => ArrayStep::ConsumeComma(ArrayParseState::ExpectElemOrClose),
            ArrayToken::BasicString | ArrayToken::LiteralString => ArrayStep::ErrMissingComma,
            ArrayToken::Other => ArrayStep::ErrNonStringElement,
        },
    }
}

/// Extract a short offending token snippet for diagnostics.
fn token_snippet(s: &str) -> &str {
    let end = s
        .find([' ', '\t', '\n', '\r', ',', ']', '#'])
        .unwrap_or(s.len());
    let tok = &s[..end];
    if tok.is_empty() {
        s.chars().next().map_or("", |c| &s[..c.len_utf8()])
    } else {
        tok
    }
}

/// Parse a single- or multi-line TOML array of strings starting immediately
/// after `[`.
fn parse_string_array(mut rest: &str) -> Result<Vec<String>, String> {
    let mut items = Vec::new();
    let mut state = ArrayParseState::Start;
    loop {
        rest = skip_ws_and_comments(rest);
        let token = match rest.as_bytes().first().copied() {
            None => ArrayToken::Eof,
            Some(b']') => ArrayToken::CloseBracket,
            Some(b',') => ArrayToken::Comma,
            Some(b'"') => ArrayToken::BasicString,
            Some(b'\'') => ArrayToken::LiteralString,
            Some(_) => ArrayToken::Other,
        };
        // Every token but `Eof` / `Other` is one ASCII byte, so `&rest[1..]`
        // below is always on a char boundary.
        match array_parse_transition(state, token) {
            ArrayStep::Finish => {
                check_line_trailer(&rest[1..])?;
                if items.is_empty() {
                    return Err(format!("{CONFIG_ERR} array must not be empty"));
                }
                return Ok(items);
            }
            ArrayStep::ConsumeComma(next) => {
                rest = &rest[1..];
                state = next;
            }
            ArrayStep::ParseBasicString(next) => {
                let (s, after) = parse_basic_string(&rest[1..])?;
                items.push(non_empty_path(s)?);
                rest = after;
                state = next;
            }
            ArrayStep::ParseLiteralString(next) => {
                let (s, after) = parse_literal_string(&rest[1..])?;
                items.push(non_empty_path(s)?);
                rest = after;
                state = next;
            }
            ArrayStep::ErrUnterminated => {
                return Err(format!(
                    "{CONFIG_ERR} array is unterminated (missing closing `]`)"
                ));
            }
            ArrayStep::ErrUnexpectedComma => {
                return Err(format!("{CONFIG_ERR} array has unexpected `,`"));
            }
            ArrayStep::ErrMissingComma => {
                return Err(format!(
                    "{CONFIG_ERR} array is missing `,` between elements"
                ));
            }
            ArrayStep::ErrNonStringElement => {
                let tok = token_snippet(rest);
                if tok.starts_with('[') {
                    return Err(format!(
                        "{CONFIG_ERR} array is unterminated or contains non-string element `{tok}`"
                    ));
                }
                return Err(format!(
                    "{CONFIG_ERR} array elements must be strings, found `{tok}`"
                ));
            }
        }
    }
}

/// Parse the value of `schema = ...`, starting right after `=`.
fn parse_schema_value(input: &str) -> Result<Vec<String>, String> {
    let rest = skip_hws(input);
    if let Some(body) = rest.strip_prefix('"') {
        let (s, after) = parse_basic_string(body)?;
        check_line_trailer(after)?;
        return Ok(vec![non_empty_path(s)?]);
    }
    if let Some(body) = rest.strip_prefix('\'') {
        let (s, after) = parse_literal_string(body)?;
        check_line_trailer(after)?;
        return Ok(vec![non_empty_path(s)?]);
    }
    if let Some(body) = rest.strip_prefix('[') {
        return parse_string_array(body);
    }
    let line = rest.split(['\n', '\r']).next().unwrap_or(rest).trim_end();
    if line.is_empty() || line.starts_with('#') {
        return Err(format!(
            "{CONFIG_ERR} must be a string or an array of strings, found empty value"
        ));
    }
    Err(format!(
        "{CONFIG_ERR} must be a string or an array of strings, found `{line}`"
    ))
}

/// Parse a TOML key (`a`, `"a"`, `'a'`, or a dotted `a."b".c`), returning
/// its segments and the input after it. `None` when `s` does not start with
/// a key.
fn parse_key(mut s: &str) -> Option<(Vec<String>, &str)> {
    let mut segments = Vec::new();
    loop {
        s = skip_hws(s);
        let (segment, after) = if let Some(body) = s.strip_prefix('"') {
            parse_basic_string(body).ok()?
        } else if let Some(body) = s.strip_prefix('\'') {
            parse_literal_string(body).ok()?
        } else {
            let end = s
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                .unwrap_or(s.len());
            if end == 0 {
                return None;
            }
            (s[..end].to_owned(), &s[end..])
        };
        segments.push(segment);
        s = skip_hws(after);
        match s.strip_prefix('.') {
            Some(next) => s = next,
            None => return Some((segments, s)),
        }
    }
}

/// Skip a TOML basic string (single- or multi-line) starting at its
/// opening `"`, without interpreting escapes. Unterminated: `""`.
fn skip_basic_string(s: &str) -> &str {
    let (body, multi) = match s.strip_prefix("\"\"\"") {
        Some(body) => (body, true),
        None => (s.get(1..).unwrap_or(""), false),
    };
    let mut chars = body.char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '\\' => {
                chars.next();
            }
            '"' if !multi => return &body[idx + 1..],
            '"' if body[idx..].starts_with("\"\"\"") => {
                // Up to two more quotes right before the delimiter are content.
                let mut end = idx + 3;
                for _ in 0..2 {
                    if body[end..].starts_with('"') {
                        end += 1;
                    }
                }
                return &body[end..];
            }
            '\n' if !multi => return &body[idx..],
            _ => {}
        }
    }
    ""
}

/// Skip a TOML literal string (single- or multi-line) starting at its
/// opening `'`. Unterminated: `""`.
fn skip_literal_string(s: &str) -> &str {
    if let Some(body) = s.strip_prefix("'''") {
        return body.find("'''").map_or("", |idx| {
            let mut end = idx + 3;
            for _ in 0..2 {
                if body[end..].starts_with('\'') {
                    end += 1;
                }
            }
            &body[end..]
        });
    }
    let body = s.get(1..).unwrap_or("");
    match body.find(['\'', '\n']) {
        Some(idx) if body[idx..].starts_with('\'') => &body[idx + 1..],
        Some(idx) => &body[idx..],
        None => "",
    }
}

/// Skip the value of a key other than `schema` (starting right after `=`),
/// so nothing inside it (multi-line strings and arrays, inline tables, `#`
/// or `[` inside strings) is mistaken for a key or a table header. Cargo
/// rejects malformed TOML before any macro runs, so this does not validate:
/// an unterminated value just ends the scan.
fn skip_value(s: &str) -> &str {
    let mut s = skip_hws(s);
    let mut depth = 0usize;
    loop {
        match s.as_bytes().first().copied() {
            None => return "",
            Some(b'"') => s = skip_basic_string(s),
            Some(b'\'') => s = skip_literal_string(s),
            Some(b'#') if depth > 0 => s = skip_line(s),
            Some(b'[' | b'{') => {
                depth += 1;
                s = &s[1..];
            }
            Some(b']' | b'}') if depth > 0 => {
                depth -= 1;
                s = &s[1..];
            }
            // A scalar (or the rest of the line after a string): the value
            // ends with the line.
            Some(_) if depth == 0 => return skip_line(s),
            Some(_) => {
                let first = s.chars().next().map_or(1, char::len_utf8);
                let next = s[first..]
                    .find(['"', '\'', '#', '[', ']', '{', '}'])
                    .map_or(s.len(), |idx| idx + first);
                s = &s[next..];
            }
        }
        if depth == 0 {
            return skip_line(s);
        }
    }
}

/// Which table the scanner is in: the key paths of a `[table]` prefix
/// every key below it; keys under `[[array.of.tables]]` (or a malformed
/// header) never name `package.metadata.artemis.schema`.
enum TableContext {
    Table(Vec<String>),
    Unmatched,
}

/// The `schema` key of the `[package.metadata.artemis]` table of a
/// Cargo.toml, read without a TOML crate. The value is a basic (`"..."`,
/// with escapes) or literal (`'...'`) single-line string, or a single- or
/// multi-line array of them (with `#` comments and a trailing comma). The
/// key may also be written as a dotted or quoted key (`artemis.schema = ...`
/// under `[package.metadata]`). Other keys' values are skipped structurally,
/// so their strings, multi-line strings, arrays and inline tables cannot be
/// mistaken for a header or for `schema`.
///
/// ```
/// use artemis_macros_impl::sdl::parse_crate_config;
/// let toml = "[package]\nname = \"x\"\n\n[package.metadata.artemis]\nschema = \"schema/app.graphql\"\n";
/// assert_eq!(parse_crate_config(toml).unwrap(), Some(vec!["schema/app.graphql".to_owned()]));
/// let toml = "[package.metadata.artemis]\nschema = [\n  \"a.graphql\", # comment\n  'b/',\n]\n";
/// assert_eq!(parse_crate_config(toml).unwrap().unwrap().len(), 2);
/// assert_eq!(parse_crate_config("[package]\n").unwrap(), None);
/// ```
pub fn parse_crate_config(toml: &str) -> Result<Option<Vec<String>>, String> {
    let mut table = TableContext::Table(Vec::new());
    let mut rest = toml;
    loop {
        rest = skip_ws_and_comments(rest);
        if rest.is_empty() {
            return Ok(None);
        }
        if let Some(header) = rest.strip_prefix('[') {
            let (array, header) = match header.strip_prefix('[') {
                Some(inner) => (true, inner),
                None => (false, header),
            };
            table = match parse_key(header) {
                Some((path, after)) if !array && after.starts_with(']') => {
                    TableContext::Table(path)
                }
                Some(_) | None => TableContext::Unmatched,
            };
            rest = skip_line(rest);
            continue;
        }
        let Some((key, after_key)) = parse_key(rest) else {
            rest = skip_line(rest);
            continue;
        };
        let Some(value) = after_key.strip_prefix('=') else {
            rest = skip_line(rest);
            continue;
        };
        let is_schema = match &table {
            TableContext::Table(prefix) => prefix
                .iter()
                .chain(&key)
                .map(String::as_str)
                .eq(SCHEMA_KEY_PATH),
            TableContext::Unmatched => false,
        };
        if is_schema {
            return parse_schema_value(value).map(Some);
        }
        let is_artemis_inline_table = match &table {
            TableContext::Table(prefix) => {
                skip_hws(value).starts_with('{')
                    && prefix
                        .iter()
                        .chain(&key)
                        .map(String::as_str)
                        .eq(SCHEMA_KEY_PATH[..3].iter().copied())
            }
            TableContext::Unmatched => false,
        };
        if is_artemis_inline_table {
            return Err(
                "[package.metadata.artemis] must be a `[package.metadata.artemis]` table \
                 header, not an inline table"
                    .to_owned(),
            );
        }
        rest = skip_value(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_crate_config_single_line_and_literal_strings() {
        let basic = "[package]\nname = \"x\"\n\n[package.metadata.artemis]\nschema = \"schema/app.graphql\"\n";
        assert_eq!(
            parse_crate_config(basic).unwrap(),
            Some(vec!["schema/app.graphql".to_owned()])
        );

        let with_comment =
            "[package.metadata.artemis] # config\nschema = \"schema/#v1/app.graphql\" # inline\n";
        assert_eq!(
            parse_crate_config(with_comment).unwrap(),
            Some(vec!["schema/#v1/app.graphql".to_owned()])
        );

        let literal = "[package.metadata.artemis]\nschema = 'schema/app.graphql'\n";
        assert_eq!(
            parse_crate_config(literal).unwrap(),
            Some(vec!["schema/app.graphql".to_owned()])
        );

        let literal_backslash =
            "[package.metadata.artemis]\nschema = 'schema\\app.graphql' # win\n";
        assert_eq!(
            parse_crate_config(literal_backslash).unwrap(),
            Some(vec!["schema\\app.graphql".to_owned()])
        );

        let escaped = "[package.metadata.artemis]\nschema = \"dir\\\\\\\"a\\\".graphql\"\n";
        assert_eq!(
            parse_crate_config(escaped).unwrap(),
            Some(vec!["dir\\\"a\".graphql".to_owned()])
        );

        assert_eq!(
            parse_crate_config("[package]\nname = \"x\"\n").unwrap(),
            None
        );
        assert_eq!(
            parse_crate_config("[package.metadata.artemis.sub]\nschema = \"ignored.graphql\"\n")
                .unwrap(),
            None
        );
    }

    #[test]
    fn parse_crate_config_single_and_multiline_arrays() {
        let single_line = "[package.metadata.artemis]\nschema = [\"a.graphql\", 'b/'] # two\n";
        assert_eq!(
            parse_crate_config(single_line).unwrap(),
            Some(vec!["a.graphql".to_owned(), "b/".to_owned()])
        );

        let single_line_trailing = "[package.metadata.artemis]\nschema = ['a.graphql',]\n";
        assert_eq!(
            parse_crate_config(single_line_trailing).unwrap(),
            Some(vec!["a.graphql".to_owned()])
        );

        let multi_line = "\
[package]
name = \"demo\"

[package.metadata.artemis]
schema = [
    # base schema
    \"schema/globals.graphqls\", # inline comment with ]
    'schema/subgraph/', # trailing comma below
] # closing comment

[dependencies]
";
        assert_eq!(
            parse_crate_config(multi_line).unwrap(),
            Some(vec![
                "schema/globals.graphqls".to_owned(),
                "schema/subgraph/".to_owned(),
            ])
        );

        let multi_line_no_trailing_crlf = "[package.metadata.artemis]\r\nschema = [\r\n  \"a].graphql\",\r\n  'b#1.graphql'\r\n]\r\n";
        assert_eq!(
            parse_crate_config(multi_line_no_trailing_crlf).unwrap(),
            Some(vec!["a].graphql".to_owned(), "b#1.graphql".to_owned()])
        );
    }

    #[test]
    fn parse_crate_config_rejects_malformed_and_unterminated() {
        let unterminated_eof = "[package.metadata.artemis]\nschema = [\n  \"a.graphql\",\n";
        let err = parse_crate_config(unterminated_eof).unwrap_err();
        assert!(err.contains("unterminated"), "{err}");

        let unterminated_section =
            "[package.metadata.artemis]\nschema = [\n  \"a.graphql\",\n[dependencies]\n";
        let err = parse_crate_config(unterminated_section).unwrap_err();
        assert!(err.contains("unterminated"), "{err}");

        let non_string_int = "[package.metadata.artemis]\nschema = [\"a.graphql\", 123]\n";
        let err = parse_crate_config(non_string_int).unwrap_err();
        assert!(
            err.contains("must be strings") && err.contains("123"),
            "{err}"
        );

        let non_string_bool = "[package.metadata.artemis]\nschema = [true]\n";
        let err = parse_crate_config(non_string_bool).unwrap_err();
        assert!(
            err.contains("must be strings") && err.contains("true"),
            "{err}"
        );

        let empty = "[package.metadata.artemis]\nschema = [\n  # nothing here\n]\n";
        let err = parse_crate_config(empty).unwrap_err();
        assert!(err.contains("empty"), "{err}");

        let missing_comma = "[package.metadata.artemis]\nschema = [\"a.graphql\" \"b.graphql\"]\n";
        let err = parse_crate_config(missing_comma).unwrap_err();
        assert!(err.contains("missing `,`"), "{err}");

        assert!(
            parse_crate_config("[package.metadata.artemis]\nschema = [, \"a.graphql\"]\n").is_err()
        );
        assert!(
            parse_crate_config(
                "[package.metadata.artemis]\nschema = [\"a.graphql\", , \"b.graphql\"]\n"
            )
            .is_err()
        );
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = \"a.graphql\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = 'a.graphql\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = ['a.graphql]\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = 123\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = \n").is_err());
        assert!(
            parse_crate_config("[package.metadata.artemis]\nschema = \"a.graphql\" extra\n")
                .is_err()
        );
        assert!(
            parse_crate_config("[package.metadata.artemis]\nschema = [\"a.graphql\"] extra\n")
                .is_err()
        );
    }

    #[test]
    fn parse_crate_config_skips_other_keys_values_structurally() {
        let nested_array = "\
[package.metadata.artemis]
pairs = [
  [\"a\", \"b\"]
]
schema = \"schema/app.graphql\"
";
        assert_eq!(
            parse_crate_config(nested_array).unwrap(),
            Some(vec!["schema/app.graphql".to_owned()])
        );

        let multi_line_strings = r#"
[package]
description = """
[package.metadata.artemis]
schema = "evil-basic.graphql"
"""
readme = '''
[package.metadata.artemis]
schema = 'evil-literal.graphql'
'''

[package.metadata.artemis]
notes = """quoted \""" inside"""""
more = '''x'''''
schema = "real.graphql"
"#;
        assert_eq!(
            parse_crate_config(multi_line_strings).unwrap(),
            Some(vec!["real.graphql".to_owned()])
        );

        let tricky = r##"
[package.metadata.artemis]
a = "# not a comment [x] schema = 'no'"
b = { c = "]", d = [1, 2] } # ]
e = [ # [
  'f]', "g#",
]
schema = ["foo#bar.graphql", 'baz]#.graphql']
after = "ignored"
"##;
        assert_eq!(
            parse_crate_config(tricky).unwrap(),
            Some(vec![
                "foo#bar.graphql".to_owned(),
                "baz]#.graphql".to_owned()
            ])
        );

        assert_eq!(
            parse_crate_config(
                "[package.metadata.artemis]\n[package.metadata.other]\nschema = \"x\"\n"
            )
            .unwrap(),
            None
        );
        assert_eq!(
            parse_crate_config("[[package.metadata.artemis]]\nschema = \"x\"\n").unwrap(),
            None
        );
        assert_eq!(
            parse_crate_config("schema = \"x\"\n[package.metadata.artemis]\n").unwrap(),
            None
        );
    }

    #[test]
    fn parse_crate_config_dotted_and_quoted_keys() {
        let expected = Some(vec!["a.graphql".to_owned()]);
        for toml in [
            "[package.metadata]\nartemis.schema = \"a.graphql\"\n",
            "[package]\nmetadata.artemis.schema = 'a.graphql'\n",
            "package.metadata.artemis.schema = [\"a.graphql\"]\n",
            "[ package . metadata . \"artemis\" ]\n\"schema\" = \"a.graphql\"\n",
            "[package.'metadata'.artemis]\n'schema' = 'a.graphql'\n",
        ] {
            assert_eq!(parse_crate_config(toml).unwrap(), expected, "{toml}");
        }

        assert_eq!(
            parse_crate_config("[\"package.metadata\".artemis]\nschema = \"a\"\n").unwrap(),
            None
        );

        let err =
            parse_crate_config("[package.metadata]\nartemis = { schema = \"a\" }\n").unwrap_err();
        assert!(err.contains("inline table"), "{err}");
    }

    #[test]
    fn parse_crate_config_string_escapes_and_empty_paths() {
        assert_eq!(
            parse_crate_config(
                "[package.metadata.artemis]\nschema = \"sch\\u0065ma/\\U0001F600.graphql\"\n"
            )
            .unwrap(),
            Some(vec!["schema/\u{1F600}.graphql".to_owned()])
        );
        for bad in [
            r#"schema = "a\q.graphql""#,
            r#"schema = "a\u12.graphql""#,
            r#"schema = "a\uD800.graphql""#,
        ] {
            let toml = format!("[package.metadata.artemis]\n{bad}\n");
            assert!(parse_crate_config(&toml).is_err(), "{bad}");
        }

        for empty in [r#"schema = """#, "schema = ''", r#"schema = ["a", ""]"#] {
            let toml = format!("[package.metadata.artemis]\n{empty}\n");
            let err = parse_crate_config(&toml).unwrap_err();
            assert!(err.contains("must not be empty"), "{empty}: {err}");
        }

        for multi in [r#"schema = """a.graphql""""#, "schema = '''a.graphql'''"] {
            let toml = format!("[package.metadata.artemis]\n{multi}\n");
            let err = parse_crate_config(&toml).unwrap_err();
            assert!(err.contains("multi-line"), "{multi}: {err}");
        }
    }

    #[test]
    fn parse_crate_config_never_panics_on_truncated_input() {
        let full = r#"
[package.metadata]
x = ["é", '''ü''', { y = """z""" }, ä] # ä
[package.metadata.artemis]
schema = [
  "a\u00e9.graphql", # é
  'b/',
]
"#;
        for (idx, _) in full.char_indices() {
            let _ = parse_crate_config(&full[..idx]);
        }
        assert_eq!(
            parse_crate_config(full).unwrap(),
            Some(vec!["a\u{e9}.graphql".to_owned(), "b/".to_owned()])
        );
    }
}
