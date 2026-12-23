//! Recursive-descent GraphQL parser with source spans and error recovery.

use std::str::FromStr;

use crate::ast::{
    Argument, Definition, Directive, DirectiveDefinition, DirectiveExtension, DirectiveLocation,
    DirectiveLocationKind, Document, EnumTypeDefinition, EnumTypeExtension, EnumValueDefinition,
    Field, FieldDefinition, FragmentDefinition, FragmentSpread, InlineFragment,
    InputObjectTypeDefinition, InputObjectTypeExtension, InputValueDefinition,
    InterfaceTypeDefinition, InterfaceTypeExtension, Name, ObjectField, ObjectTypeDefinition,
    ObjectTypeExtension, OperationDefinition, OperationType, RootOperationTypeDefinition,
    ScalarTypeDefinition, ScalarTypeExtension, SchemaCoordinate, SchemaDefinition, SchemaExtension,
    Selection, SelectionSet, StringValue, Type, TypeDefinition, TypeExtension, UnionTypeDefinition,
    UnionTypeExtension, Value, ValueKind, VariableDefinition,
};
use crate::compact_str::CompactStr;
use crate::diagnostics::Diagnostics;
use crate::error::{ParseError, ParseErrorKind};
use crate::lexer::{Lexer, RawToken, TokenKind, decode_block_string, decode_single_line_string};
use crate::span::{SourceLocation, Span};

/// Configuration options for the GraphQL parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOptions {
    /// Maximum nesting depth for recursive constructs (selection sets, values, types).
    ///
    /// Defaults to `256`.
    pub max_nesting_depth: usize,
    /// Maximum number of errors recorded before stopping error collection.
    ///
    /// The first error is always recorded, so `0` behaves like `1`: a failed
    /// parse (including a `max_tokens` or `max_comments` abort, which returns a
    /// truncated document) is never reported as a success. Errors past the cap
    /// are dropped without being built, so their cost does not grow with the
    /// source size.
    ///
    /// Defaults to `100`.
    pub max_errors: usize,
    /// Whether empty selection sets (`{ }`) are accepted (current GraphQL spec draft).
    ///
    /// Defaults to `true` to match `graphql-js` v17+ / current spec draft. Set to
    /// `false` for strict Oct 2021 grammar compliance.
    pub allow_empty_selection_sets: bool,
    /// Optional maximum number of lexical tokens (excluding comments and EOF).
    pub max_tokens: Option<usize>,
    /// Optional maximum number of `#` comments.
    pub max_comments: Option<usize>,
    /// Optional maximum source length in bytes checked prior to lexing.
    pub max_source_bytes: Option<usize>,
}

impl Default for ParseOptions {
    fn default() -> Self {
        Self {
            max_nesting_depth: 256,
            max_errors: 100,
            allow_empty_selection_sets: true,
            max_tokens: None,
            max_comments: None,
            max_source_bytes: None,
        }
    }
}

/// Output of parsing a GraphQL document, containing both any recovered AST and
/// all lexical/syntax errors encountered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseOutput {
    /// Parsed (or partially recovered) document AST.
    pub document: Document,
    /// All lexical and syntax errors encountered, in source order.
    pub errors: Vec<ParseError>,
    /// Number of lexical tokens consumed (excluding comments and EOF).
    pub token_count: usize,
}

impl ParseOutput {
    /// Return `true` if parsing succeeded with zero errors.
    #[inline]
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    /// Return `true` if one or more errors were recorded.
    #[inline]
    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }

    /// Convert this output into a standard `Result`, returning `Ok(document)`
    /// only when there are no errors.
    pub fn into_result(self) -> Result<Document, Vec<ParseError>> {
        if self.errors.is_empty() {
            Ok(self.document)
        } else {
            Err(self.errors)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DocumentMode {
    Any,
    Executable,
    TypeSystem,
}

/// Parse a GraphQL document (executable definitions, type system definitions,
/// and type system extensions).
pub fn parse(source: &str) -> ParseOutput {
    parse_with_options(source, ParseOptions::default())
}

/// Parse a GraphQL document with explicit [`ParseOptions`].
pub fn parse_with_options(source: &str, options: ParseOptions) -> ParseOutput {
    parse_document_in_mode(source, options, DocumentMode::Any)
}

/// Parse an executable GraphQL document (operations and fragments only).
///
/// Type system definitions encountered in the document are reported as
/// [`ParseErrorKind::InvalidSyntax`] errors while recovery continues.
pub fn parse_executable(source: &str) -> ParseOutput {
    parse_document_in_mode(source, ParseOptions::default(), DocumentMode::Executable)
}

/// Parse a GraphQL type system document (SDL definitions and extensions only).
///
/// Executable definitions encountered in the document are reported as
/// [`ParseErrorKind::InvalidSyntax`] errors while recovery continues.
pub fn parse_type_system(source: &str) -> ParseOutput {
    parse_document_in_mode(source, ParseOptions::default(), DocumentMode::TypeSystem)
}

/// Parse a single GraphQL value (variables allowed).
pub fn parse_value(source: &str) -> Result<Value, Vec<ParseError>> {
    parse_value_with_options(source, ParseOptions::default())
}

/// Parse a single GraphQL value with explicit [`ParseOptions`].
pub fn parse_value_with_options(
    source: &str,
    options: ParseOptions,
) -> Result<Value, Vec<ParseError>> {
    parse_single_value(source, false, options)
}

/// Parse a single constant GraphQL value (variables disallowed).
pub fn parse_const_value(source: &str) -> Result<Value, Vec<ParseError>> {
    parse_single_value(source, true, ParseOptions::default())
}

/// Parse a GraphQL Schema Coordinate (e.g. `User`, `User.name`, `User.posts(first:)`,
/// `@deprecated`, `@deprecated(reason:)`).
///
/// Per the GraphQL specification, schema coordinates do not allow ignored tokens
/// (whitespace, comments, commas, or BOM).
pub fn parse_schema_coordinate(source: &str) -> Result<SchemaCoordinate, ParseError> {
    let bytes = source.as_bytes();
    let len = bytes.len();
    if len > u32::MAX as usize {
        return Err(ParseError::new(
            ParseErrorKind::SourceLimitExceeded,
            "schema coordinate exceeds maximum supported size of 4 GiB",
            Span::empty(0),
            source,
        ));
    }

    let mut pos = 0usize;
    let coord = if bytes.first() == Some(&b'@') {
        pos += 1;
        let directive_name = read_coord_name(source, &mut pos)?;
        if bytes.get(pos) == Some(&b'(') {
            pos += 1;
            let argument_name = read_coord_name(source, &mut pos)?;
            expect_coord_byte(source, &mut pos, b':')?;
            let close = expect_coord_byte(source, &mut pos, b')')?;
            SchemaCoordinate::DirectiveArgument {
                directive_name,
                argument_name,
                span: Span::from_usize(0, close + 1),
            }
        } else {
            SchemaCoordinate::Directive {
                span: Span::from_usize(0, pos),
                directive_name,
            }
        }
    } else {
        let type_name = read_coord_name(source, &mut pos)?;
        if bytes.get(pos) == Some(&b'.') {
            pos += 1;
            let member_name = read_coord_name(source, &mut pos)?;
            if bytes.get(pos) == Some(&b'(') {
                pos += 1;
                let argument_name = read_coord_name(source, &mut pos)?;
                expect_coord_byte(source, &mut pos, b':')?;
                let close = expect_coord_byte(source, &mut pos, b')')?;
                SchemaCoordinate::Argument {
                    type_name,
                    member_name,
                    argument_name,
                    span: Span::from_usize(0, close + 1),
                }
            } else {
                SchemaCoordinate::Member {
                    span: Span::from_usize(0, pos),
                    type_name,
                    member_name,
                }
            }
        } else {
            SchemaCoordinate::Type {
                span: Span::from_usize(0, pos),
                type_name,
            }
        }
    };

    if pos < len {
        let ch = source[pos..].chars().next().unwrap_or('\0');
        let end = pos + ch.len_utf8();
        return Err(ParseError::new(
            ParseErrorKind::UnexpectedToken,
            format!("expected <EOF>, found '{}'", ch.escape_debug()),
            Span::from_usize(pos, end),
            source,
        ));
    }

    Ok(coord)
}

fn read_coord_name(source: &str, pos: &mut usize) -> Result<Name, ParseError> {
    let bytes = source.as_bytes();
    let len = bytes.len();
    let start = *pos;
    if start >= len {
        return Err(ParseError::new(
            ParseErrorKind::UnexpectedEof,
            "expected Name, found <EOF>",
            Span::from_usize(start, start),
            source,
        ));
    }
    let b = bytes[start];
    if !(b.is_ascii_alphabetic() || b == b'_') {
        let ch = source[start..].chars().next().unwrap_or('\0');
        let end = start + ch.len_utf8();
        return Err(ParseError::new(
            ParseErrorKind::UnexpectedCharacter,
            format!(
                "invalid character '{}' in schema coordinate",
                ch.escape_debug()
            ),
            Span::from_usize(start, end),
            source,
        ));
    }
    *pos += 1;
    while *pos < len && (bytes[*pos].is_ascii_alphanumeric() || bytes[*pos] == b'_') {
        *pos += 1;
    }
    Ok(Name::new(
        &source[start..*pos],
        Span::from_usize(start, *pos),
    ))
}

fn expect_coord_byte(source: &str, pos: &mut usize, expected: u8) -> Result<usize, ParseError> {
    let bytes = source.as_bytes();
    if *pos >= bytes.len() {
        return Err(ParseError::new(
            ParseErrorKind::UnexpectedEof,
            format!("expected '{}', found <EOF>", expected as char),
            Span::from_usize(*pos, *pos),
            source,
        ));
    }
    if bytes[*pos] != expected {
        let ch = source[*pos..].chars().next().unwrap_or('\0');
        let end = *pos + ch.len_utf8();
        return Err(ParseError::new(
            ParseErrorKind::UnexpectedCharacter,
            format!(
                "expected '{}', found '{}'",
                expected as char,
                ch.escape_debug()
            ),
            Span::from_usize(*pos, end),
            source,
        ));
    }
    let at = *pos;
    *pos += 1;
    Ok(at)
}

/// Parse a single GraphQL type reference (e.g. `[User!]!`).
pub fn parse_type(source: &str) -> Result<Type, Vec<ParseError>> {
    parse_type_with_options(source, ParseOptions::default())
}

/// Parse a single GraphQL type reference (e.g. `[User!]!`) with explicit [`ParseOptions`].
pub fn parse_type_with_options(
    source: &str,
    options: ParseOptions,
) -> Result<Type, Vec<ParseError>> {
    if let Err(err) = check_source_length(source, options) {
        return Err(vec![err]);
    }

    let mut parser = Parser::new(source, options);
    let ty = parser.parse_type();
    if !parser.at(TokenKind::Eof) {
        let tok = parser.current;
        parser.error_unexpected(tok, "end of input");
    }
    match ty {
        Some(t) if parser.diag.is_empty() => Ok(t),
        _ => Err(parser.diag.into_vec()),
    }
}

/// Parse a GraphQL field set — a selection set body without outer `{ ... }`
/// braces (such as the `fields` argument of Federation's `@key`, `@requires`,
/// or `@provides`).
///
/// This checks syntax only: aliases, arguments, directives, and fragments are
/// accepted, even where the consumer of the field set (such as Federation)
/// forbids them. A field set that selects nothing is always an error.
///
/// Spans on all returned AST nodes are 0-based byte offsets directly into
/// `source`.
///
/// ```
/// # use artemis_parser::parse_field_set;
/// let set = parse_field_set("id profile { profileId }").unwrap();
/// assert_eq!(set.selections.len(), 2);
/// assert!(parse_field_set("").is_err());
/// ```
pub fn parse_field_set(source: &str) -> Result<SelectionSet, Vec<ParseError>> {
    parse_field_set_with_options(source, ParseOptions::default())
}

/// Parse a GraphQL field set (a selection set body without outer `{ ... }`
/// braces) with explicit [`ParseOptions`].
///
/// The top-level selections are at depth 0, so
/// [`ParseOptions::max_nesting_depth`] counts only the braces written in
/// `source`. [`ParseOptions::allow_empty_selection_sets`] applies to nested
/// selection sets; an empty `source` is rejected either way.
///
/// Spans on all returned AST nodes are 0-based byte offsets directly into
/// `source`.
pub fn parse_field_set_with_options(
    source: &str,
    options: ParseOptions,
) -> Result<SelectionSet, Vec<ParseError>> {
    if let Err(err) = check_source_length(source, options) {
        return Err(vec![err]);
    }

    let mut parser = Parser::new(source, options);
    if parser.at(TokenKind::Eof) {
        if parser.diag.is_empty() {
            parser.push_error(
                ParseErrorKind::UnexpectedEof,
                "expected a field selection, found <EOF>",
                parser.current.span(),
            );
        }
        return Err(parser.diag.into_vec());
    }

    let selections = parser.parse_selection_set_items();
    if !parser.at(TokenKind::Eof) {
        let tok = parser.current;
        parser.error_unexpected(tok, "end of input");
    }

    if !parser.diag.is_empty() {
        return Err(parser.diag.into_vec());
    }

    let span = match (selections.first(), selections.last()) {
        (Some(first), Some(last)) => first.span().merge(last.span()),
        _ => Span::empty(0),
    };
    Ok(SelectionSet { selections, span })
}

fn check_source_length(source: &str, options: ParseOptions) -> Result<(), ParseError> {
    if source.len() > u32::MAX as usize {
        return Err(ParseError::new(
            ParseErrorKind::SourceLimitExceeded,
            "document exceeds maximum supported size of 4 GiB",
            Span::empty(0),
            source,
        ));
    }
    if let Some(limit) = options.max_source_bytes
        && source.len() > limit
    {
        return Err(ParseError::new(
            ParseErrorKind::SourceLimitExceeded,
            format!("source contains more than {limit} bytes; parsing aborted"),
            Span::from_usize(limit, limit),
            source,
        ));
    }
    Ok(())
}

fn parse_single_value(
    source: &str,
    const_only: bool,
    options: ParseOptions,
) -> Result<Value, Vec<ParseError>> {
    if let Err(err) = check_source_length(source, options) {
        return Err(vec![err]);
    }

    let mut parser = Parser::new(source, options);
    let value = parser.parse_value(const_only);
    if !parser.at(TokenKind::Eof) {
        let tok = parser.current;
        parser.error_unexpected(tok, "end of input");
    }
    match value {
        Some(v) if parser.diag.is_empty() => Ok(v),
        _ => Err(parser.diag.into_vec()),
    }
}

fn parse_document_in_mode(source: &str, options: ParseOptions, mode: DocumentMode) -> ParseOutput {
    if let Err(err) = check_source_length(source, options) {
        return ParseOutput {
            document: Document {
                definitions: Vec::new(),
                span: Span::empty(0),
            },
            errors: vec![err],
            token_count: 0,
        };
    }

    let mut parser = Parser::new(source, options);
    let document = parser.parse_document(mode);
    ParseOutput {
        document,
        errors: parser.diag.into_vec(),
        token_count: parser.token_count,
    }
}

/// Internal recursive-descent parser with 2-token lookahead.
struct Parser<'src> {
    source: &'src str,
    lexer: Lexer<'src>,
    current: RawToken,
    peeked: Option<RawToken>,
    /// The error list: its only writer (`spec/Diagnostics.tla`).
    diag: Diagnostics,
    options: ParseOptions,
    token_limit: usize,
    depth: usize,
    /// Total non-EOF lexical tokens produced by the lexer.
    token_count: usize,
    /// Cached line boundary from the most recent parser error so subsequent
    /// errors in source order compute their `SourceLocation` incrementally.
    last_err_line: usize,
    last_err_line_start: usize,
}

impl<'src> Parser<'src> {
    fn new(source: &'src str, options: ParseOptions) -> Self {
        let mut lexer = Lexer::new(source);
        if let Some(limit) = options.max_comments {
            lexer = lexer.max_comments(limit);
        }
        let mut diag = Diagnostics::new(options.max_errors);
        let mut token_count = 0usize;
        let token_limit = options.max_tokens.unwrap_or(usize::MAX);
        let current = lexer.next_parser_token(&mut diag, &mut token_count, token_limit);
        Self {
            source,
            lexer,
            current,
            peeked: None,
            diag,
            options,
            token_limit,
            depth: 0,
            token_count,
            last_err_line: 1,
            last_err_line_start: 0,
        }
    }

    /// Position of `current` in the token stream (tokens counted up to and
    /// including `current`), used to guarantee forward progress during error
    /// recovery without maintaining a separate counter on every token.
    ///
    /// Only `advance()` moves it; `peek()` never does. A peeked real token was
    /// counted in `token_count` and is discounted here; a peeked EOF was never
    /// counted, so it must not be discounted (see `spec/TokenStream.tla`).
    #[inline]
    fn token_index(&self) -> usize {
        let lookahead_counted = matches!(self.peeked, Some(tok) if tok.kind != TokenKind::Eof);
        self.token_count - usize::from(lookahead_counted)
    }

    #[inline]
    fn text(&self, tok: RawToken) -> &'src str {
        &self.source[tok.start_usize()..tok.end_usize()]
    }

    #[inline]
    fn bytes(&self, tok: RawToken) -> &'src [u8] {
        &self.source.as_bytes()[tok.start_usize()..tok.end_usize()]
    }

    #[inline]
    fn current_bytes(&self) -> &'src [u8] {
        &self.source.as_bytes()[self.current.start_usize()..self.current.end_usize()]
    }

    #[inline]
    fn at(&self, kind: TokenKind) -> bool {
        self.current.kind == kind
    }

    #[inline]
    fn at_keyword(&self, kw: &str) -> bool {
        self.current.kind == TokenKind::Name && self.current_bytes() == kw.as_bytes()
    }

    #[inline]
    fn at_string(&self) -> bool {
        matches!(
            self.current.kind,
            TokenKind::String | TokenKind::BlockString
        )
    }

    /// Token after `current`. EOF is absorbing: once `current` is EOF the
    /// lookahead is that same EOF and the lexer is not pulled again.
    #[inline]
    fn peek(&mut self) -> RawToken {
        if let Some(tok) = self.peeked {
            return tok;
        }
        if self.current.kind == TokenKind::Eof {
            return self.current;
        }
        let tok =
            self.lexer
                .next_parser_token(&mut self.diag, &mut self.token_count, self.token_limit);
        self.peeked = Some(tok);
        tok
    }

    #[inline]
    fn advance(&mut self) -> RawToken {
        let prev = self.current;
        if prev.kind != TokenKind::Eof {
            self.current = if self.peeked.is_some() {
                self.take_peeked()
            } else {
                self.lexer.next_parser_token(
                    &mut self.diag,
                    &mut self.token_count,
                    self.token_limit,
                )
            };
        }
        prev
    }

    #[cold]
    #[inline(never)]
    fn take_peeked(&mut self) -> RawToken {
        self.peeked.take().unwrap_or(self.current)
    }

    #[inline]
    fn name_from_tok(&self, tok: RawToken) -> Name {
        Name {
            value: CompactStr::from_ascii_source(self.source, tok.start_usize(), tok.end_usize()),
            span: tok.span(),
        }
    }

    #[inline]
    fn eat(&mut self, kind: TokenKind) -> Option<RawToken> {
        if self.at(kind) {
            Some(self.advance())
        } else {
            None
        }
    }

    #[inline]
    fn eat_keyword(&mut self, kw: &str) -> Option<RawToken> {
        if self.at_keyword(kw) {
            Some(self.advance())
        } else {
            None
        }
    }

    #[inline]
    fn expect(&mut self, kind: TokenKind) -> Option<RawToken> {
        if self.at(kind) {
            Some(self.advance())
        } else {
            let tok = self.current;
            self.error_unexpected(tok, kind.as_str());
            None
        }
    }

    #[inline]
    fn expect_keyword(&mut self, kw: &str) -> Option<RawToken> {
        if self.at_keyword(kw) {
            Some(self.advance())
        } else {
            let tok = self.current;
            self.error_expected_keyword(tok, kw);
            None
        }
    }

    #[cold]
    #[inline(never)]
    fn error_expected_keyword(&mut self, tok: RawToken, kw: &str) {
        if !self.diag.wants() {
            return;
        }
        self.error_unexpected(tok, &format!("'{kw}'"));
    }

    /// Raise an error in the error list and keep the lexer's `report` flag in
    /// step with its phase (the phase only changes on a raise).
    #[inline]
    fn raise(&mut self, build: impl FnOnce() -> ParseError) {
        self.diag.raise(build);
        self.lexer.sync_report(&self.diag);
    }

    #[cold]
    #[inline(never)]
    fn push_error(&mut self, kind: ParseErrorKind, message: impl Into<String>, span: Span) {
        let source = self.source;
        let mut last_line = self.last_err_line;
        let mut last_line_start = self.last_err_line_start;
        self.diag.raise(|| {
            let (location, line_start) = SourceLocation::from_offset_since(
                source,
                span.start_usize(),
                last_line,
                last_line_start,
            );
            last_line = location.line;
            last_line_start = line_start;
            ParseError {
                kind,
                message: message.into(),
                span,
                location,
            }
        });
        self.last_err_line = last_line;
        self.last_err_line_start = last_line_start;
        self.lexer.sync_report(&self.diag);
    }

    #[cold]
    #[inline(never)]
    fn error_unexpected(&mut self, tok: RawToken, expected: &str) {
        if !self.diag.wants() {
            return; // Saturated: the error would be dropped; skip formatting it.
        }
        let mut message = String::with_capacity(expected.len() + 32);
        message.push_str("expected ");
        message.push_str(expected);
        message.push_str(", found ");
        let kind = if tok.kind == TokenKind::Eof {
            message.push_str("<EOF>");
            ParseErrorKind::UnexpectedEof
        } else {
            match tok.kind {
                TokenKind::Name => {
                    message.push_str("Name '");
                    message.push_str(self.text(tok));
                    message.push('\'');
                }
                TokenKind::Int => {
                    message.push_str("Int '");
                    message.push_str(self.text(tok));
                    message.push('\'');
                }
                TokenKind::Float => {
                    message.push_str("Float '");
                    message.push_str(self.text(tok));
                    message.push('\'');
                }
                TokenKind::String => message.push_str("String"),
                TokenKind::BlockString => message.push_str("BlockString"),
                other => message.push_str(other.as_str()),
            }
            ParseErrorKind::UnexpectedToken
        };
        self.push_error(kind, message, tok.span());
    }

    /// Enter the body of a nested construct opened by `open` (`{` of a
    /// selection set or object value, `[` of a list value or list type).
    ///
    /// `enter_nested` / `leave_nested` are the only writers of `depth`
    /// (`spec/Nesting.tla`, actions `Open` and `Close`). Below
    /// `max_nesting_depth` this goes one level deeper and returns `true`; the
    /// caller parses the body and then calls `leave_nested` on every path. At
    /// the limit it records `NestingLimitExceeded`, skips to the matching
    /// `close` without recursing, leaves `depth` unchanged and returns `false`.
    ///
    /// A closure-taking `nested(open, close, body)` combinator encodes the
    /// pairing in the type system but measured ~4% slower on small queries, so
    /// the pairing is checked instead by `nesting_tests` and `leave_nested`'s
    /// debug assertion.
    #[inline]
    fn enter_nested(&mut self, open: RawToken, close: TokenKind) -> bool {
        if self.depth >= self.options.max_nesting_depth {
            self.refuse_nested(open, close);
            return false;
        }
        self.depth += 1;
        true
    }

    #[cold]
    #[inline(never)]
    fn refuse_nested(&mut self, open: RawToken, close: TokenKind) {
        self.error_nesting_limit(open.span());
        self.skip_balanced(open.kind, close);
    }
    #[cold]
    #[inline(never)]
    fn error_nesting_limit(&mut self, span: Span) {
        if !self.diag.wants() {
            return;
        }
        self.push_error(
            ParseErrorKind::NestingLimitExceeded,
            format!(
                "maximum parser nesting depth of {} exceeded",
                self.options.max_nesting_depth
            ),
            span,
        );
    }

    /// Leave a body entered with [`Self::enter_nested`].
    #[inline]
    fn leave_nested(&mut self) {
        debug_assert!(self.depth > 0, "leave_nested without enter_nested");
        self.depth -= 1;
    }
    // -------------------------------------------------------------------------
    // Document & Top-level Definitions
    // -------------------------------------------------------------------------

    fn parse_document(&mut self, mode: DocumentMode) -> Document {
        if self.at(TokenKind::Eof) {
            if self.diag.is_empty() {
                self.push_error(
                    ParseErrorKind::UnexpectedEof,
                    "expected a definition, found <EOF>",
                    self.current.span(),
                );
            }
            return Document {
                definitions: Vec::new(),
                span: Span::empty(0),
            };
        }

        let initial_cap = if self.source.len() < 512 {
            1
        } else if self.source.len() >= 4096 {
            (self.source.len() / 135).clamp(16, 4096)
        } else {
            (self.source.len() / 220).clamp(4, 2048)
        };
        let mut definitions = Vec::with_capacity(initial_cap);

        while !self.at(TokenKind::Eof) {
            let before = self.token_index();
            if let Some(def) = self.parse_definition() {
                match mode {
                    DocumentMode::Any => definitions.push(def),
                    DocumentMode::Executable => {
                        if def.is_executable() {
                            definitions.push(def);
                        } else {
                            self.push_error(
                                ParseErrorKind::InvalidSyntax,
                                "type system definitions are not allowed in an executable document",
                                def.span(),
                            );
                        }
                    }
                    DocumentMode::TypeSystem => {
                        if def.is_type_system() {
                            definitions.push(def);
                        } else {
                            self.push_error(
                                ParseErrorKind::InvalidSyntax,
                                "executable definitions are not allowed in a type system document",
                                def.span(),
                            );
                        }
                    }
                }
            } else {
                self.recover_top_level(before);
            }
        }

        let span = match (definitions.first(), definitions.last()) {
            (Some(first), Some(last)) => first.span().merge(last.span()),
            _ => Span::empty(0),
        };

        Document { definitions, span }
    }

    fn parse_definition(&mut self) -> Option<Definition> {
        match self.current.kind {
            TokenKind::BraceL => self.parse_shorthand_operation().map(Definition::Operation),
            TokenKind::String | TokenKind::BlockString => {
                let description = self.parse_string_value()?;
                self.parse_described_definition(description)
            }
            TokenKind::Name => self.parse_keyword_definition(None),
            _ => {
                let tok = self.current;
                self.error_unexpected(tok, "a GraphQL definition");
                None
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn parse_described_definition(&mut self, description: StringValue) -> Option<Definition> {
        if self.at(TokenKind::Name) {
            if self.current_bytes() == b"extend" {
                self.push_error(
                    ParseErrorKind::InvalidSyntax,
                    "unexpected description, only GraphQL definitions support descriptions",
                    description.span,
                );
                let kw = self.advance();
                return self.parse_extension(kw.span());
            }
            return self.parse_keyword_definition(Some(description));
        }
        if self.at(TokenKind::BraceL) {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "unexpected description, descriptions are not supported on shorthand queries",
                description.span,
            );
            return self.parse_shorthand_operation().map(Definition::Operation);
        }

        let tok = self.current;
        self.error_unexpected(tok, "a GraphQL definition after description");
        None
    }

    fn parse_keyword_definition(&mut self, description: Option<StringValue>) -> Option<Definition> {
        match self.current_bytes() {
            b"query" => {
                let kw = self.advance();
                self.parse_named_operation_definition(description, OperationType::Query, kw.span())
                    .map(Definition::Operation)
            }
            b"mutation" => {
                let kw = self.advance();
                self.parse_named_operation_definition(
                    description,
                    OperationType::Mutation,
                    kw.span(),
                )
                .map(Definition::Operation)
            }
            b"subscription" => {
                let kw = self.advance();
                self.parse_named_operation_definition(
                    description,
                    OperationType::Subscription,
                    kw.span(),
                )
                .map(Definition::Operation)
            }
            b"fragment" => {
                let kw = self.advance();
                self.parse_fragment_definition(description, kw.span())
                    .map(Definition::Fragment)
            }
            b"schema" => {
                let kw = self.advance();
                self.parse_schema_definition(description, kw.span())
                    .map(Definition::Schema)
            }
            b"scalar" => {
                let kw = self.advance();
                self.parse_scalar_type_definition(description, kw.span())
                    .map(|t| Definition::Type(TypeDefinition::Scalar(t)))
            }
            b"type" => {
                let kw = self.advance();
                self.parse_object_type_definition(description, kw.span())
                    .map(|t| Definition::Type(TypeDefinition::Object(t)))
            }
            b"interface" => {
                let kw = self.advance();
                self.parse_interface_type_definition(description, kw.span())
                    .map(|t| Definition::Type(TypeDefinition::Interface(t)))
            }
            b"union" => {
                let kw = self.advance();
                self.parse_union_type_definition(description, kw.span())
                    .map(|t| Definition::Type(TypeDefinition::Union(t)))
            }
            b"enum" => {
                let kw = self.advance();
                self.parse_enum_type_definition(description, kw.span())
                    .map(|t| Definition::Type(TypeDefinition::Enum(t)))
            }
            b"input" => {
                let kw = self.advance();
                self.parse_input_object_type_definition(description, kw.span())
                    .map(|t| Definition::Type(TypeDefinition::InputObject(t)))
            }
            b"directive" => {
                let kw = self.advance();
                self.parse_directive_definition(description, kw.span())
                    .map(Definition::Directive)
            }
            b"extend" if description.is_none() => {
                let kw = self.advance();
                self.parse_extension(kw.span())
            }
            _ => {
                let tok = self.current;
                let expected = if description.is_some() {
                    "a GraphQL definition after description"
                } else {
                    "a GraphQL definition"
                };
                self.error_unexpected(tok, expected);
                None
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn recover_top_level(&mut self, before_index: usize) {
        if self.token_index() == before_index && !self.at(TokenKind::Eof) {
            self.advance();
        }
        while !self.at(TokenKind::Eof) {
            if self.is_top_level_start() {
                break;
            }
            self.advance();
        }
    }

    fn is_top_level_start(&mut self) -> bool {
        if self.at(TokenKind::BraceL) {
            return true;
        }
        if self.at_string() {
            let next = self.peek();
            return next.kind == TokenKind::Name && is_describable_keyword(self.bytes(next));
        }
        self.at(TokenKind::Name) && is_top_level_keyword(self.current_bytes())
    }

    // -------------------------------------------------------------------------
    // Executable Definitions
    // -------------------------------------------------------------------------

    fn parse_shorthand_operation(&mut self) -> Option<OperationDefinition> {
        let selection_set = self.parse_selection_set()?;
        let span = selection_set.span;
        Some(OperationDefinition {
            description: None,
            operation_type: OperationType::Query,
            shorthand: true,
            name: None,
            variable_definitions: Vec::new(),
            directives: Vec::new(),
            selection_set,
            span,
        })
    }

    fn parse_named_operation_definition(
        &mut self,
        description: Option<StringValue>,
        operation_type: OperationType,
        op_span: Span,
    ) -> Option<OperationDefinition> {
        let start_span = description.as_ref().map_or(op_span, |d| d.span);
        let name = if self.at(TokenKind::Name) {
            Some(self.parse_name()?)
        } else {
            None
        };
        let variable_definitions = if self.at(TokenKind::ParenL) {
            self.parse_variable_definitions()
        } else {
            Vec::new()
        };
        let directives = self.parse_directives(false);
        let selection_set = self.parse_selection_set()?;
        let span = start_span.merge(selection_set.span);

        Some(OperationDefinition {
            description,
            operation_type,
            shorthand: false,
            name,
            variable_definitions,
            directives,
            selection_set,
            span,
        })
    }

    fn parse_operation_type(&mut self) -> Option<(OperationType, Span)> {
        if self.at(TokenKind::Name) {
            let op = match self.current_bytes() {
                b"query" => Some(OperationType::Query),
                b"mutation" => Some(OperationType::Mutation),
                b"subscription" => Some(OperationType::Subscription),
                _ => None,
            };
            if let Some(op_ty) = op {
                let tok = self.advance();
                return Some((op_ty, tok.span()));
            }
        }
        let tok = self.current;
        self.error_unexpected(tok, "'query', 'mutation', or 'subscription'");
        None
    }

    fn parse_variable_definitions(&mut self) -> Vec<VariableDefinition> {
        let Some(open) = self.eat(TokenKind::ParenL) else {
            return Vec::new();
        };

        if self.at(TokenKind::ParenR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "variable definitions cannot be empty",
                open.span().merge(close.span()),
            );
            return Vec::new();
        }

        let vars = self.parse_delimited_items(
            TokenKind::ParenR,
            6,
            Self::parse_variable_definition,
            |p| p.at(TokenKind::Dollar) || p.at_string(),
        );

        self.expect(TokenKind::ParenR);
        vars
    }

    fn parse_variable_definition(&mut self) -> Option<VariableDefinition> {
        let description = if self.at_string() {
            Some(self.parse_string_value()?)
        } else {
            None
        };
        let dollar = self.expect(TokenKind::Dollar)?;
        let start_span = description.as_ref().map_or(dollar.span(), |d| d.span);
        let name = self.parse_name()?;
        self.expect(TokenKind::Colon)?;
        let ty = self.parse_type()?;
        let mut end_span = ty.span();

        let default_value = if self.eat(TokenKind::Equals).is_some() {
            let val = self.parse_value(true)?;
            end_span = val.span;
            Some(val)
        } else {
            None
        };

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        Some(VariableDefinition {
            description,
            name,
            ty,
            default_value,
            directives,
            span: start_span.merge(end_span),
        })
    }

    fn parse_selection_set(&mut self) -> Option<SelectionSet> {
        let open = self.expect(TokenKind::BraceL)?;
        if !self.enter_nested(open, TokenKind::BraceR) {
            return None;
        }

        if self.at(TokenKind::BraceR) {
            let close = self.advance();
            if !self.options.allow_empty_selection_sets {
                self.push_error(
                    ParseErrorKind::InvalidSyntax,
                    "selection set cannot be empty",
                    close.span(),
                );
            }
            self.leave_nested();
            return Some(SelectionSet {
                selections: Vec::new(),
                span: open.span().merge(close.span()),
            });
        }

        let selections = self.parse_selection_set_items();

        let close_span = self
            .expect(TokenKind::BraceR)
            .map_or(self.current.span(), RawToken::span);
        self.leave_nested();

        Some(SelectionSet {
            selections,
            span: open.span().merge(close_span),
        })
    }

    #[inline]
    fn next_selection_item(&mut self) -> Option<Selection> {
        loop {
            if self.current.kind == TokenKind::Name {
                let tok = self.advance();
                if !matches!(
                    self.current.kind,
                    TokenKind::Colon | TokenKind::ParenL | TokenKind::At | TokenKind::BraceL
                ) {
                    let name = self.name_from_tok(tok);
                    let span = name.span;
                    return Some(Selection::Field(Field {
                        alias: None,
                        name,
                        arguments: Vec::new(),
                        directives: Vec::new(),
                        selection_set: None,
                        span,
                    }));
                }
                let before = self.token_index().saturating_sub(1);
                if let Some(field) = self.parse_field_after_name(tok) {
                    return Some(Selection::Field(field));
                }
                self.recover_until(before, TokenKind::BraceR, |p| {
                    p.at(TokenKind::Spread) || p.at(TokenKind::Name)
                });
                continue;
            }
            if matches!(self.current.kind, TokenKind::BraceR | TokenKind::Eof) {
                return None;
            }
            let before = self.token_index();
            if self.current.kind == TokenKind::Spread {
                if let Some(sel) = self.parse_fragment_spread_or_inline() {
                    return Some(sel);
                }
            } else {
                let tok = self.current;
                self.error_unexpected(tok, TokenKind::Name.as_str());
            }
            self.recover_until(before, TokenKind::BraceR, |p| {
                p.at(TokenKind::Spread) || p.at(TokenKind::Name)
            });
        }
    }

    #[inline]
    fn parse_selection_set_items(&mut self) -> Vec<Selection> {
        let Some(first) = self.next_selection_item() else {
            return Vec::new();
        };
        if self.at(TokenKind::BraceR) {
            return vec![first];
        }
        let Some(second) = self.next_selection_item() else {
            return vec![first];
        };
        if self.at(TokenKind::BraceR) {
            return vec![first, second];
        }
        let Some(third) = self.next_selection_item() else {
            return vec![first, second];
        };
        if self.at(TokenKind::BraceR) {
            return vec![first, second, third];
        }
        let mut selections = Vec::with_capacity(8);
        selections.push(first);
        selections.push(second);
        selections.push(third);
        loop {
            if self.current.kind == TokenKind::Name {
                let tok = self.advance();
                if !matches!(
                    self.current.kind,
                    TokenKind::Colon | TokenKind::ParenL | TokenKind::At | TokenKind::BraceL
                ) {
                    let name = self.name_from_tok(tok);
                    let span = name.span;
                    selections.push(Selection::Field(Field {
                        alias: None,
                        name,
                        arguments: Vec::new(),
                        directives: Vec::new(),
                        selection_set: None,
                        span,
                    }));
                    continue;
                }
                let before = self.token_index().saturating_sub(1);
                if let Some(field) = self.parse_field_after_name(tok) {
                    selections.push(Selection::Field(field));
                } else {
                    self.recover_until(before, TokenKind::BraceR, |p| {
                        p.at(TokenKind::Spread) || p.at(TokenKind::Name)
                    });
                }
                continue;
            }
            if matches!(self.current.kind, TokenKind::BraceR | TokenKind::Eof) {
                break;
            }
            let before = self.token_index();
            if self.current.kind == TokenKind::Spread {
                if let Some(sel) = self.parse_fragment_spread_or_inline() {
                    selections.push(sel);
                    continue;
                }
            } else {
                let tok = self.current;
                self.error_unexpected(tok, TokenKind::Name.as_str());
            }
            self.recover_until(before, TokenKind::BraceR, |p| {
                p.at(TokenKind::Spread) || p.at(TokenKind::Name)
            });
        }
        selections
    }

    #[inline(never)]
    fn parse_field_after_name(&mut self, first_tok: RawToken) -> Option<Field> {
        let first = self.name_from_tok(first_tok);
        let (alias, name) = if self.eat(TokenKind::Colon).is_some() {
            let field_name = self.parse_name()?;
            (Some(first), field_name)
        } else {
            (None, first)
        };

        let start_span = alias.as_ref().map_or(name.span, |a| a.span);
        let mut end_span = name.span;

        let arguments = if self.at(TokenKind::ParenL) {
            let (args, args_end) = self.parse_arguments(false);
            if let Some(sp) = args_end {
                end_span = sp;
            }
            args
        } else {
            Vec::new()
        };

        let directives = self.parse_directives(false);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let selection_set = if self.at(TokenKind::BraceL) {
            let ss = self.parse_selection_set()?;
            end_span = ss.span;
            Some(ss)
        } else {
            None
        };

        Some(Field {
            alias,
            name,
            arguments,
            directives,
            selection_set,
            span: start_span.merge(end_span),
        })
    }

    fn parse_arguments(&mut self, const_only: bool) -> (Vec<Argument>, Option<Span>) {
        let Some(open) = self.eat(TokenKind::ParenL) else {
            return (Vec::new(), None);
        };

        if self.at(TokenKind::ParenR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "argument list cannot be empty",
                open.span().merge(close.span()),
            );
            return (Vec::new(), Some(close.span()));
        }

        let args = self.parse_delimited_items(
            TokenKind::ParenR,
            4,
            |p| p.parse_argument(const_only),
            |p| p.at(TokenKind::Name) && p.peek().kind == TokenKind::Colon,
        );

        let close_span = self.expect(TokenKind::ParenR).map(RawToken::span);
        (args, close_span)
    }

    #[inline]
    fn parse_argument(&mut self, const_only: bool) -> Option<Argument> {
        let name = self.parse_name()?;
        self.expect(TokenKind::Colon)?;
        let value = self.parse_value(const_only)?;
        let span = name.span.merge(value.span);
        Some(Argument { name, value, span })
    }

    #[inline(never)]
    fn parse_fragment_spread_or_inline(&mut self) -> Option<Selection> {
        let spread = self.advance();

        if self.at(TokenKind::Name) && self.current_bytes() != b"on" {
            let name = self.parse_name()?;
            let mut end_span = name.span;
            let directives = self.parse_directives(false);
            if let Some(last) = directives.last() {
                end_span = last.span;
            }
            return Some(Selection::FragmentSpread(FragmentSpread {
                name,
                directives,
                span: spread.span().merge(end_span),
            }));
        }

        let type_condition = if self.eat_keyword("on").is_some() {
            Some(self.parse_name()?)
        } else {
            None
        };

        let directives = self.parse_directives(false);
        let selection_set = self.parse_selection_set()?;
        let span = spread.span().merge(selection_set.span);

        Some(Selection::InlineFragment(InlineFragment {
            type_condition,
            directives,
            selection_set,
            span,
        }))
    }

    fn parse_fragment_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<FragmentDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_fragment_name()?;
        self.expect_keyword("on")?;
        let type_condition = self.parse_name()?;
        let directives = self.parse_directives(false);
        let selection_set = self.parse_selection_set()?;
        let span = start_span.merge(selection_set.span);

        Some(FragmentDefinition {
            description,
            name,
            type_condition,
            directives,
            selection_set,
            span,
        })
    }

    fn parse_fragment_name(&mut self) -> Option<Name> {
        if self.at_keyword("on") {
            let tok = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "fragment name cannot be 'on'",
                tok.span(),
            );
            return None;
        }
        self.parse_name()
    }

    // -------------------------------------------------------------------------
    // Values, Types & Directives
    // -------------------------------------------------------------------------

    fn parse_value(&mut self, const_only: bool) -> Option<Value> {
        let tok = self.current;
        match tok.kind {
            TokenKind::Dollar => {
                let dollar = self.advance();
                if const_only && !self.at(TokenKind::Name) {
                    self.error_unexpected(dollar, "a constant value");
                    return None;
                }
                let name = self.parse_name()?;
                let span = dollar.span().merge(name.span);
                if const_only && self.diag.wants() {
                    self.push_error(
                        ParseErrorKind::InvalidSyntax,
                        format!("unexpected variable '${}' in constant value", name.value),
                        span,
                    );
                }
                Some(Value::new(ValueKind::Variable(name), span))
            }
            TokenKind::Int => {
                self.advance();
                Some(Value::new(
                    ValueKind::Int(CompactStr::from_ascii_source(
                        self.source,
                        tok.start_usize(),
                        tok.end_usize(),
                    )),
                    tok.span(),
                ))
            }
            TokenKind::Float => {
                self.advance();
                Some(Value::new(
                    ValueKind::Float(CompactStr::from_ascii_source(
                        self.source,
                        tok.start_usize(),
                        tok.end_usize(),
                    )),
                    tok.span(),
                ))
            }
            TokenKind::String | TokenKind::BlockString => {
                let sv = self.parse_string_value()?;
                let span = sv.span;
                Some(Value::new(ValueKind::String(sv), span))
            }
            TokenKind::Name => {
                self.advance();
                let kind = match self.bytes(tok) {
                    b"true" => ValueKind::Boolean(true),
                    b"false" => ValueKind::Boolean(false),
                    b"null" => ValueKind::Null,
                    _ => ValueKind::Enum(self.name_from_tok(tok)),
                };
                Some(Value::new(kind, tok.span()))
            }
            TokenKind::BracketL => self.parse_list_value(const_only),
            TokenKind::BraceL => self.parse_object_value(const_only),
            _ => {
                self.error_unexpected(tok, "a value");
                None
            }
        }
    }

    fn parse_list_value(&mut self, const_only: bool) -> Option<Value> {
        let open = self.advance();
        if !self.enter_nested(open, TokenKind::BracketR) {
            return None;
        }

        let items = self.parse_delimited_items(
            TokenKind::BracketR,
            4,
            |p| p.parse_value(const_only),
            is_value_start,
        );

        let close_span = self
            .expect(TokenKind::BracketR)
            .map_or(self.current.span(), RawToken::span);
        self.leave_nested();

        Some(Value::new(
            ValueKind::List(items),
            open.span().merge(close_span),
        ))
    }

    fn parse_object_value(&mut self, const_only: bool) -> Option<Value> {
        let open = self.advance();
        if !self.enter_nested(open, TokenKind::BraceR) {
            return None;
        }

        let fields = self.parse_delimited_items(
            TokenKind::BraceR,
            4,
            |p| p.parse_object_field(const_only),
            |p| p.at(TokenKind::Name) && p.peek().kind == TokenKind::Colon,
        );

        let close_span = self
            .expect(TokenKind::BraceR)
            .map_or(self.current.span(), RawToken::span);
        self.leave_nested();

        Some(Value::new(
            ValueKind::Object(fields),
            open.span().merge(close_span),
        ))
    }

    #[inline]
    fn parse_object_field(&mut self, const_only: bool) -> Option<ObjectField> {
        let name = self.parse_name()?;
        self.expect(TokenKind::Colon)?;
        let value = self.parse_value(const_only)?;
        let span = name.span.merge(value.span);
        Some(ObjectField { name, value, span })
    }

    #[inline]
    fn parse_type(&mut self) -> Option<Type> {
        if self.at(TokenKind::Name) {
            let tok = self.advance();
            if self.at(TokenKind::Bang) {
                let bang = self.advance();
                // Reject double non-null (`T!!`) with a clear error.
                if self.at(TokenKind::Bang) {
                    self.error_double_non_null();
                }
                let span = Span::new(tok.span().start, bang.span().end);
                return Some(Type::NonNullNamed {
                    name: self.name_from_tok(tok),
                    span,
                });
            }
            return Some(Type::Named(self.name_from_tok(tok)));
        }
        self.parse_non_named_type()
    }

    #[inline(never)]
    fn parse_non_named_type(&mut self) -> Option<Type> {
        if self.at(TokenKind::BracketL) {
            let (inner, list_span) = self.parse_list_type()?;
            if let Some(bang) = self.eat(TokenKind::Bang) {
                let span = Span::new(list_span.start, bang.span().end);
                // Reject double non-null (`[T]!!`) with a clear error.
                if self.at(TokenKind::Bang) {
                    self.error_double_non_null();
                }
                return Some(Type::NonNullList { inner, span });
            }
            return Some(Type::List {
                inner,
                span: list_span,
            });
        }
        let tok = self.current;
        self.error_unexpected(tok, TokenKind::Name.as_str());
        None
    }

    #[inline(never)]
    fn parse_list_type(&mut self) -> Option<(Box<Type>, Span)> {
        let open = self.advance();
        if !self.enter_nested(open, TokenKind::BracketR) {
            return None;
        }
        let inner = self.parse_type();
        let close = self.expect(TokenKind::BracketR);
        self.leave_nested();
        let inner = inner?;
        let close_span = close.map_or(inner.span(), RawToken::span);
        Some((Box::new(inner), open.span().merge(close_span)))
    }

    #[cold]
    #[inline(never)]
    fn error_double_non_null(&mut self) {
        let extra = self.advance();
        self.push_error(
            ParseErrorKind::InvalidSyntax,
            "unexpected '!' on already non-null type",
            extra.span(),
        );
    }

    #[inline]
    fn parse_directives(&mut self, const_only: bool) -> Vec<Directive> {
        if !self.at(TokenKind::At) {
            return Vec::new();
        }
        self.parse_directives_nonempty(const_only)
    }

    #[inline(never)]
    fn parse_directives_nonempty(&mut self, const_only: bool) -> Vec<Directive> {
        let Some(first) = self.next_directive(const_only) else {
            return Vec::new();
        };
        if !self.at(TokenKind::At) {
            return vec![first];
        }
        let Some(second) = self.next_directive(const_only) else {
            return vec![first];
        };
        if !self.at(TokenKind::At) {
            return vec![first, second];
        }
        let mut directives = Vec::with_capacity(4);
        directives.push(first);
        directives.push(second);
        while let Some(dir) = self.next_directive(const_only) {
            directives.push(dir);
        }
        directives
    }

    #[inline]
    fn next_directive(&mut self, const_only: bool) -> Option<Directive> {
        while self.at(TokenKind::At) {
            let before = self.token_index();
            if let Some(dir) = self.parse_directive(const_only) {
                return Some(dir);
            }
            if self.token_index() == before {
                self.advance();
            }
        }
        None
    }

    fn parse_directive(&mut self, const_only: bool) -> Option<Directive> {
        let at = self.advance();
        let name = self.parse_name()?;
        let (arguments, args_end) = if self.at(TokenKind::ParenL) {
            self.parse_arguments(const_only)
        } else {
            (Vec::new(), None)
        };
        let end_span = args_end.unwrap_or(name.span);
        Some(Directive {
            name,
            arguments,
            span: at.span().merge(end_span),
        })
    }

    #[inline]
    fn parse_name(&mut self) -> Option<Name> {
        let tok = self.expect(TokenKind::Name)?;
        Some(self.name_from_tok(tok))
    }

    fn parse_string_value(&mut self) -> Option<StringValue> {
        if !self.at_string() {
            let tok = self.current;
            self.error_unexpected(tok, "String");
            return None;
        }
        let tok = self.advance();
        let span = tok.span();
        if tok.kind == TokenKind::BlockString {
            let raw = self.text(tok);
            let decoded = decode_block_string(raw);
            Some(StringValue::new(decoded, true, span))
        } else {
            let start = tok.start_usize();
            let end = tok.end_usize();
            let inner_start = start + 1;
            let inner_end = end - 1;
            if !self.source.as_bytes()[inner_start..inner_end].contains(&b'\\') {
                return Some(StringValue {
                    value: CompactStr::from_ascii_source(self.source, inner_start, inner_end),
                    block: false,
                    span,
                });
            }
            let raw = self.text(tok);
            match decode_single_line_string(raw, span, self.source) {
                Ok(decoded) => Some(StringValue::new(decoded, false, span)),
                Err(err) => {
                    self.raise(move || err);
                    None
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Type System Definitions (SDL)
    // -------------------------------------------------------------------------

    #[inline(never)]
    fn parse_schema_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<SchemaDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let directives = self.parse_directives(true);
        let (root_operation_types, end_span) = self.parse_root_operation_types_required()?;
        Some(SchemaDefinition {
            description,
            directives,
            root_operation_types,
            span: start_span.merge(end_span),
        })
    }

    fn parse_root_operation_types_required(
        &mut self,
    ) -> Option<(Vec<RootOperationTypeDefinition>, Span)> {
        let open = self.expect(TokenKind::BraceL)?;
        let mut ops = Vec::new();
        if self.at(TokenKind::BraceR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "schema root operation types block cannot be empty",
                open.span().merge(close.span()),
            );
            return Some((ops, close.span()));
        }

        while !self.at(TokenKind::BraceR) && !self.at(TokenKind::Eof) {
            let before = self.token_index();
            if let Some(op) = self.parse_root_operation_type_definition() {
                ops.push(op);
            } else {
                self.recover_until(before, TokenKind::BraceR, |p| {
                    p.at(TokenKind::Name)
                        && matches!(p.current_bytes(), b"query" | b"mutation" | b"subscription")
                });
            }
        }

        let close_span = self
            .expect(TokenKind::BraceR)
            .map_or(self.current.span(), RawToken::span);
        Some((ops, close_span))
    }

    fn parse_root_operation_type_definition(&mut self) -> Option<RootOperationTypeDefinition> {
        let (operation_type, op_span) = self.parse_operation_type()?;
        self.expect(TokenKind::Colon)?;
        let type_name = self.parse_name()?;
        let span = op_span.merge(type_name.span);
        Some(RootOperationTypeDefinition {
            operation_type,
            type_name,
            span,
        })
    }

    #[inline(never)]
    fn parse_scalar_type_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<ScalarTypeDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_name()?;
        let directives = self.parse_directives(true);
        let end_span = directives.last().map_or(name.span, |d| d.span);
        Some(ScalarTypeDefinition {
            description,
            name,
            directives,
            span: start_span.merge(end_span),
        })
    }

    fn parse_object_type_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<ObjectTypeDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let interfaces = if self.at(TokenKind::Name) {
            self.parse_implements_interfaces()
        } else {
            Vec::new()
        };
        if let Some(last) = interfaces.last() {
            end_span = last.span;
        }

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let fields = if self.at(TokenKind::BraceL) {
            let (fields, fields_end) = self.parse_fields_definition();
            if let Some(sp) = fields_end {
                end_span = sp;
            }
            fields
        } else {
            Vec::new()
        };

        Some(ObjectTypeDefinition {
            description,
            name,
            interfaces,
            directives,
            fields,
            span: start_span.merge(end_span),
        })
    }

    #[inline(never)]
    fn parse_interface_type_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<InterfaceTypeDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let interfaces = if self.at(TokenKind::Name) {
            self.parse_implements_interfaces()
        } else {
            Vec::new()
        };
        if let Some(last) = interfaces.last() {
            end_span = last.span;
        }

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let fields = if self.at(TokenKind::BraceL) {
            let (fields, fields_end) = self.parse_fields_definition();
            if let Some(sp) = fields_end {
                end_span = sp;
            }
            fields
        } else {
            Vec::new()
        };

        Some(InterfaceTypeDefinition {
            description,
            name,
            interfaces,
            directives,
            fields,
            span: start_span.merge(end_span),
        })
    }

    fn parse_implements_interfaces(&mut self) -> Vec<Name> {
        if self.eat_keyword("implements").is_none() {
            return Vec::new();
        }
        // Optional leading `&` per spec.
        self.eat(TokenKind::Amp);

        let Some(first) = self.parse_name() else {
            return Vec::new();
        };
        if !self.at(TokenKind::Amp) {
            return vec![first];
        }

        let mut types = Vec::with_capacity(4);
        types.push(first);
        while self.eat(TokenKind::Amp).is_some() {
            if let Some(next) = self.parse_name() {
                types.push(next);
            } else {
                break;
            }
        }
        types
    }

    fn parse_fields_definition(&mut self) -> (Vec<FieldDefinition>, Option<Span>) {
        let Some(open) = self.eat(TokenKind::BraceL) else {
            return (Vec::new(), None);
        };

        if self.at(TokenKind::BraceR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "fields definition block cannot be empty",
                open.span().merge(close.span()),
            );
            return (Vec::new(), Some(close.span()));
        }

        let fields =
            self.parse_delimited_items(TokenKind::BraceR, 12, Self::parse_field_definition, |p| {
                p.at_string()
                    || (p.at(TokenKind::Name)
                        && matches!(p.peek().kind, TokenKind::ParenL | TokenKind::Colon))
            });

        let close_span = self.expect(TokenKind::BraceR).map(RawToken::span);
        (fields, close_span)
    }

    #[inline]
    fn parse_field_definition(&mut self) -> Option<FieldDefinition> {
        // Fast path for plain SDL fields (`name: Type`) without description or arguments.
        if self.current.kind == TokenKind::Name {
            let name_tok = self.advance();
            let name = self.name_from_tok(name_tok);
            let arguments = if self.at(TokenKind::ParenL) {
                self.parse_arguments_definition().0
            } else {
                Vec::new()
            };
            self.expect(TokenKind::Colon)?;
            let ty = self.parse_type()?;
            if !self.at(TokenKind::At) {
                let span = Span::new(name.span.start, ty.span().end);
                return Some(FieldDefinition {
                    description: None,
                    name,
                    arguments,
                    ty,
                    directives: Vec::new(),
                    span,
                });
            }
            let directives = self.parse_directives_nonempty(true);
            let end_span = directives.last().map_or_else(|| ty.span(), |d| d.span);
            let start = name.span.start;
            return Some(FieldDefinition {
                description: None,
                name,
                arguments,
                ty,
                directives,
                span: Span::new(start, end_span.end),
            });
        }

        let description = if self.at_string() {
            Some(self.parse_string_value()?)
        } else {
            None
        };
        let name = self.parse_name()?;
        let start_span = description.as_ref().map_or(name.span, |d| d.span);
        let arguments = if self.at(TokenKind::ParenL) {
            self.parse_arguments_definition().0
        } else {
            Vec::new()
        };
        self.expect(TokenKind::Colon)?;
        let ty = self.parse_type()?;
        let mut end_span = ty.span();
        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        Some(FieldDefinition {
            description,
            name,
            arguments,
            ty,
            directives,
            span: start_span.merge(end_span),
        })
    }

    fn parse_arguments_definition(&mut self) -> (Vec<InputValueDefinition>, Option<Span>) {
        let Some(open) = self.eat(TokenKind::ParenL) else {
            return (Vec::new(), None);
        };

        if self.at(TokenKind::ParenR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "arguments definition cannot be empty",
                open.span().merge(close.span()),
            );
            return (Vec::new(), Some(close.span()));
        }

        let args = self.parse_delimited_items(
            TokenKind::ParenR,
            4,
            Self::parse_input_value_definition,
            |p| p.at_string() || (p.at(TokenKind::Name) && p.peek().kind == TokenKind::Colon),
        );

        let close_span = self.expect(TokenKind::ParenR).map(RawToken::span);
        (args, close_span)
    }

    #[inline]
    fn parse_input_value_definition(&mut self) -> Option<InputValueDefinition> {
        if self.current.kind == TokenKind::Name {
            let name_tok = self.advance();
            let name = self.name_from_tok(name_tok);
            self.expect(TokenKind::Colon)?;
            let ty = self.parse_type()?;
            if !matches!(self.current.kind, TokenKind::Equals | TokenKind::At) {
                let span = Span::new(name.span.start, ty.span().end);
                return Some(InputValueDefinition {
                    description: None,
                    name,
                    ty,
                    default_value: None,
                    directives: Vec::new(),
                    span,
                });
            }
            let mut end_span = ty.span();
            let default_value = if self.eat(TokenKind::Equals).is_some() {
                let val = self.parse_value(true)?;
                end_span = val.span;
                Some(val)
            } else {
                None
            };
            let directives = self.parse_directives(true);
            if let Some(last) = directives.last() {
                end_span = last.span;
            }
            let start = name.span.start;
            return Some(InputValueDefinition {
                description: None,
                name,
                ty,
                default_value,
                directives,
                span: Span::new(start, end_span.end),
            });
        }

        let description = if self.at_string() {
            Some(self.parse_string_value()?)
        } else {
            None
        };
        let name = self.parse_name()?;
        let start_span = description.as_ref().map_or(name.span, |d| d.span);
        self.expect(TokenKind::Colon)?;
        let ty = self.parse_type()?;
        let mut end_span = ty.span();

        let default_value = if self.eat(TokenKind::Equals).is_some() {
            let val = self.parse_value(true)?;
            end_span = val.span;
            Some(val)
        } else {
            None
        };

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        Some(InputValueDefinition {
            description,
            name,
            ty,
            default_value,
            directives,
            span: start_span.merge(end_span),
        })
    }

    #[inline(never)]
    fn parse_union_type_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<UnionTypeDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (member_types, _) = self.parse_union_member_types();
        if let Some(last) = member_types.last() {
            end_span = last.span;
        }

        Some(UnionTypeDefinition {
            description,
            name,
            directives,
            member_types,
            span: start_span.merge(end_span),
        })
    }

    fn parse_union_member_types(&mut self) -> (Vec<Name>, bool) {
        if self.eat(TokenKind::Equals).is_none() {
            return (Vec::new(), false);
        }
        // Optional leading `|` per spec.
        self.eat(TokenKind::Pipe);

        let Some(first) = self.parse_name() else {
            return (Vec::new(), true);
        };
        if !self.at(TokenKind::Pipe) {
            return (vec![first], true);
        }

        let mut members = Vec::with_capacity(4);
        members.push(first);
        while self.eat(TokenKind::Pipe).is_some() {
            if let Some(next) = self.parse_name() {
                members.push(next);
            } else {
                break;
            }
        }
        (members, true)
    }

    fn parse_enum_type_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<EnumTypeDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (values, values_end) = self.parse_enum_values_definition();
        if let Some(sp) = values_end {
            end_span = sp;
        }

        Some(EnumTypeDefinition {
            description,
            name,
            directives,
            values,
            span: start_span.merge(end_span),
        })
    }

    fn parse_enum_values_definition(&mut self) -> (Vec<EnumValueDefinition>, Option<Span>) {
        let Some(open) = self.eat(TokenKind::BraceL) else {
            return (Vec::new(), None);
        };

        if self.at(TokenKind::BraceR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "enum values definition block cannot be empty",
                open.span().merge(close.span()),
            );
            return (Vec::new(), Some(close.span()));
        }

        let values = self.parse_delimited_items(
            TokenKind::BraceR,
            6,
            Self::parse_enum_value_definition,
            |p| {
                p.at_string()
                    || (p.at(TokenKind::Name)
                        && !matches!(p.current_bytes(), b"true" | b"false" | b"null"))
            },
        );

        let close_span = self.expect(TokenKind::BraceR).map(RawToken::span);
        (values, close_span)
    }

    #[inline]
    fn parse_enum_value_definition(&mut self) -> Option<EnumValueDefinition> {
        if self.current.kind == TokenKind::Name {
            let name = self.parse_enum_value_name()?;
            if !self.at(TokenKind::At) {
                let span = name.span;
                return Some(EnumValueDefinition {
                    description: None,
                    name,
                    directives: Vec::new(),
                    span,
                });
            }
            let directives = self.parse_directives_nonempty(true);
            let end_span = directives.last().map_or(name.span, |d| d.span);
            let start = name.span.start;
            return Some(EnumValueDefinition {
                description: None,
                name,
                directives,
                span: Span::new(start, end_span.end),
            });
        }

        let description = if self.at_string() {
            Some(self.parse_string_value()?)
        } else {
            None
        };
        let name = self.parse_enum_value_name()?;
        let start_span = description.as_ref().map_or(name.span, |d| d.span);
        let directives = self.parse_directives(true);
        let end_span = directives.last().map_or(name.span, |d| d.span);
        Some(EnumValueDefinition {
            description,
            name,
            directives,
            span: start_span.merge(end_span),
        })
    }

    fn parse_enum_value_name(&mut self) -> Option<Name> {
        let tok = self.expect(TokenKind::Name)?;
        if matches!(self.bytes(tok), b"true" | b"false" | b"null") {
            if self.diag.wants() {
                let text = self.text(tok);
                self.push_error(
                    ParseErrorKind::InvalidSyntax,
                    format!("enum value cannot be named '{text}'"),
                    tok.span(),
                );
            }
            return None;
        }
        Some(self.name_from_tok(tok))
    }

    fn parse_input_object_type_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<InputObjectTypeDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (fields, fields_end) = self.parse_input_fields_definition();
        if let Some(sp) = fields_end {
            end_span = sp;
        }

        Some(InputObjectTypeDefinition {
            description,
            name,
            directives,
            fields,
            span: start_span.merge(end_span),
        })
    }

    fn parse_input_fields_definition(&mut self) -> (Vec<InputValueDefinition>, Option<Span>) {
        let Some(open) = self.eat(TokenKind::BraceL) else {
            return (Vec::new(), None);
        };

        if self.at(TokenKind::BraceR) {
            let close = self.advance();
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "input fields definition block cannot be empty",
                open.span().merge(close.span()),
            );
            return (Vec::new(), Some(close.span()));
        }

        let fields = self.parse_delimited_items(
            TokenKind::BraceR,
            6,
            Self::parse_input_value_definition,
            |p| p.at_string() || (p.at(TokenKind::Name) && p.peek().kind == TokenKind::Colon),
        );

        let close_span = self.expect(TokenKind::BraceR).map(RawToken::span);
        (fields, close_span)
    }

    #[inline(never)]
    fn parse_directive_definition(
        &mut self,
        description: Option<StringValue>,
        kw_span: Span,
    ) -> Option<DirectiveDefinition> {
        let start_span = description.as_ref().map_or(kw_span, |d| d.span);
        self.expect(TokenKind::At)?;
        let name = self.parse_name()?;
        let (arguments, _) = self.parse_arguments_definition();
        let directives = self.parse_directives(true);
        let repeatable = self.eat_keyword("repeatable").is_some();
        self.expect_keyword("on")?;
        let locations = self.parse_directive_locations()?;
        let end_span = locations.last().map_or(name.span, |l| l.span);

        Some(DirectiveDefinition {
            description,
            name,
            arguments,
            directives,
            repeatable,
            locations,
            span: start_span.merge(end_span),
        })
    }

    fn parse_directive_locations(&mut self) -> Option<Vec<DirectiveLocation>> {
        // Optional leading `|` per spec.
        self.eat(TokenKind::Pipe);

        let first = self.parse_directive_location()?;
        if !self.at(TokenKind::Pipe) {
            return Some(vec![first]);
        }

        let mut locations = Vec::with_capacity(4);
        locations.push(first);
        while self.eat(TokenKind::Pipe).is_some() {
            if let Some(loc) = self.parse_directive_location() {
                locations.push(loc);
            } else {
                break;
            }
        }
        Some(locations)
    }

    fn parse_directive_location(&mut self) -> Option<DirectiveLocation> {
        let tok = self.expect(TokenKind::Name)?;
        let text = self.text(tok);
        if let Ok(kind) = DirectiveLocationKind::from_str(text) {
            Some(DirectiveLocation {
                kind,
                span: tok.span(),
            })
        } else {
            if self.diag.wants() {
                self.push_error(
                    ParseErrorKind::InvalidSyntax,
                    format!("unknown directive location '{text}'"),
                    tok.span(),
                );
            }
            None
        }
    }

    // -------------------------------------------------------------------------
    // Type System Extensions
    // -------------------------------------------------------------------------

    #[inline(never)]
    fn parse_extension(&mut self, extend_span: Span) -> Option<Definition> {
        if !self.at(TokenKind::Name) {
            let tok = self.current;
            self.error_unexpected(
                tok,
                "'schema', 'scalar', 'type', 'interface', 'union', 'enum', 'input', or 'directive'",
            );
            return None;
        }

        match self.current_bytes() {
            b"schema" => {
                let kw = self.advance();
                self.parse_schema_extension(extend_span, kw.span())
                    .map(Definition::SchemaExtension)
            }
            b"scalar" => {
                self.advance();
                self.parse_scalar_type_extension(extend_span)
                    .map(|t| Definition::TypeExtension(TypeExtension::Scalar(t)))
            }
            b"type" => {
                self.advance();
                self.parse_object_type_extension(extend_span)
                    .map(|t| Definition::TypeExtension(TypeExtension::Object(t)))
            }
            b"interface" => {
                self.advance();
                self.parse_interface_type_extension(extend_span)
                    .map(|t| Definition::TypeExtension(TypeExtension::Interface(t)))
            }
            b"union" => {
                self.advance();
                self.parse_union_type_extension(extend_span)
                    .map(|t| Definition::TypeExtension(TypeExtension::Union(t)))
            }
            b"enum" => {
                self.advance();
                self.parse_enum_type_extension(extend_span)
                    .map(|t| Definition::TypeExtension(TypeExtension::Enum(t)))
            }
            b"input" => {
                self.advance();
                self.parse_input_object_type_extension(extend_span)
                    .map(|t| Definition::TypeExtension(TypeExtension::InputObject(t)))
            }
            b"directive" => {
                self.advance();
                self.parse_directive_extension(extend_span)
                    .map(Definition::DirectiveExtension)
            }
            _ => {
                let tok = self.current;
                self.error_unexpected(
                    tok,
                    "'schema', 'scalar', 'type', 'interface', 'union', 'enum', 'input', or 'directive'",
                );
                None
            }
        }
    }

    fn parse_directive_extension(&mut self, extend_span: Span) -> Option<DirectiveExtension> {
        self.expect(TokenKind::At)?;
        let name = self.parse_name()?;
        let directives = self.parse_directives(true);
        let end_span = directives.last().map_or(name.span, |d| d.span);
        let span = extend_span.merge(end_span);

        if directives.is_empty() && self.diag.wants() {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "directive extension '@{}' must specify at least one directive",
                    name.value
                ),
                span,
            );
        }

        Some(DirectiveExtension {
            name,
            directives,
            span,
        })
    }

    fn parse_schema_extension(
        &mut self,
        extend_span: Span,
        kw_span: Span,
    ) -> Option<SchemaExtension> {
        let directives = self.parse_directives(true);
        let mut end_span = directives.last().map_or(kw_span, |d| d.span);

        let mut has_ops_block = false;
        let root_operation_types = if self.at(TokenKind::BraceL) {
            has_ops_block = true;
            let (ops, brace_end) = self.parse_root_operation_types_required()?;
            end_span = brace_end;
            ops
        } else {
            Vec::new()
        };

        let span = extend_span.merge(end_span);
        if directives.is_empty() && !has_ops_block {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                "schema extension must specify directives or root operation types",
                span,
            );
        }

        Some(SchemaExtension {
            directives,
            root_operation_types,
            span,
        })
    }

    fn parse_scalar_type_extension(&mut self, extend_span: Span) -> Option<ScalarTypeExtension> {
        let name = self.parse_name()?;
        let directives = self.parse_directives(true);
        let end_span = directives.last().map_or(name.span, |d| d.span);
        let span = extend_span.merge(end_span);

        if directives.is_empty() && self.diag.wants() {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "scalar extension '{}' must specify at least one directive",
                    name.value
                ),
                span,
            );
        }

        Some(ScalarTypeExtension {
            name,
            directives,
            span,
        })
    }

    fn parse_object_type_extension(&mut self, extend_span: Span) -> Option<ObjectTypeExtension> {
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let interfaces = self.parse_implements_interfaces();
        if let Some(last) = interfaces.last() {
            end_span = last.span;
        }

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (fields, fields_end) = self.parse_fields_definition();
        if let Some(sp) = fields_end {
            end_span = sp;
        }

        let span = extend_span.merge(end_span);
        if interfaces.is_empty()
            && directives.is_empty()
            && fields_end.is_none()
            && self.diag.wants()
        {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "object type extension '{}' must specify implements, directives, or fields",
                    name.value
                ),
                span,
            );
        }

        Some(ObjectTypeExtension {
            name,
            interfaces,
            directives,
            fields,
            span,
        })
    }

    fn parse_interface_type_extension(
        &mut self,
        extend_span: Span,
    ) -> Option<InterfaceTypeExtension> {
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let interfaces = self.parse_implements_interfaces();
        if let Some(last) = interfaces.last() {
            end_span = last.span;
        }

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (fields, fields_end) = self.parse_fields_definition();
        if let Some(sp) = fields_end {
            end_span = sp;
        }

        let span = extend_span.merge(end_span);
        if interfaces.is_empty()
            && directives.is_empty()
            && fields_end.is_none()
            && self.diag.wants()
        {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "interface extension '{}' must specify implements, directives, or fields",
                    name.value
                ),
                span,
            );
        }

        Some(InterfaceTypeExtension {
            name,
            interfaces,
            directives,
            fields,
            span,
        })
    }

    fn parse_union_type_extension(&mut self, extend_span: Span) -> Option<UnionTypeExtension> {
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (member_types, has_members_clause) = self.parse_union_member_types();
        if let Some(last) = member_types.last() {
            end_span = last.span;
        }

        let span = extend_span.merge(end_span);
        if directives.is_empty() && !has_members_clause && self.diag.wants() {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "union extension '{}' must specify directives or member types",
                    name.value
                ),
                span,
            );
        }

        Some(UnionTypeExtension {
            name,
            directives,
            member_types,
            span,
        })
    }

    fn parse_enum_type_extension(&mut self, extend_span: Span) -> Option<EnumTypeExtension> {
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (values, values_end) = self.parse_enum_values_definition();
        if let Some(sp) = values_end {
            end_span = sp;
        }

        let span = extend_span.merge(end_span);
        if directives.is_empty() && values_end.is_none() && self.diag.wants() {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "enum extension '{}' must specify directives or enum values",
                    name.value
                ),
                span,
            );
        }

        Some(EnumTypeExtension {
            name,
            directives,
            values,
            span,
        })
    }

    fn parse_input_object_type_extension(
        &mut self,
        extend_span: Span,
    ) -> Option<InputObjectTypeExtension> {
        let name = self.parse_name()?;
        let mut end_span = name.span;

        let directives = self.parse_directives(true);
        if let Some(last) = directives.last() {
            end_span = last.span;
        }

        let (fields, fields_end) = self.parse_input_fields_definition();
        if let Some(sp) = fields_end {
            end_span = sp;
        }

        let span = extend_span.merge(end_span);
        if directives.is_empty() && fields_end.is_none() && self.diag.wants() {
            self.push_error(
                ParseErrorKind::InvalidSyntax,
                format!(
                    "input object extension '{}' must specify directives or input fields",
                    name.value
                ),
                span,
            );
        }

        Some(InputObjectTypeExtension {
            name,
            directives,
            fields,
            span,
        })
    }

    // -------------------------------------------------------------------------
    // Recovery Helpers
    // -------------------------------------------------------------------------

    /// Parse a delimited list of items until `closing` or `Eof`, sizing 1-, 2-,
    /// and 3-element lists exactly and pre-sizing 4+ element lists to `multi_cap`
    /// without storing an `Option` wrapper in the steady-state loop.
    #[inline]
    fn parse_delimited_items<T, P, R>(
        &mut self,
        closing: TokenKind,
        multi_cap: usize,
        mut parse_one: P,
        mut is_item_start: R,
    ) -> Vec<T>
    where
        P: FnMut(&mut Self) -> Option<T>,
        R: FnMut(&mut Self) -> bool,
    {
        let Some(first) = self.next_delimited_item(closing, &mut parse_one, &mut is_item_start)
        else {
            return Vec::new();
        };
        if self.at(closing) {
            return vec![first];
        }
        let Some(second) = self.next_delimited_item(closing, &mut parse_one, &mut is_item_start)
        else {
            return vec![first];
        };
        if self.at(closing) {
            return vec![first, second];
        }
        let Some(third) = self.next_delimited_item(closing, &mut parse_one, &mut is_item_start)
        else {
            return vec![first, second];
        };
        if self.at(closing) {
            return vec![first, second, third];
        }
        let mut items = Vec::with_capacity(multi_cap);
        items.push(first);
        items.push(second);
        items.push(third);
        while let Some(item) = self.next_delimited_item(closing, &mut parse_one, &mut is_item_start)
        {
            items.push(item);
        }
        items
    }

    #[inline]
    fn next_delimited_item<T, P, R>(
        &mut self,
        closing: TokenKind,
        parse_one: &mut P,
        is_item_start: &mut R,
    ) -> Option<T>
    where
        P: FnMut(&mut Self) -> Option<T>,
        R: FnMut(&mut Self) -> bool,
    {
        while !self.at(closing) && !self.at(TokenKind::Eof) {
            let before = self.token_index();
            if let Some(item) = parse_one(self) {
                return Some(item);
            }
            self.recover_until(before, closing, &mut *is_item_start);
        }
        None
    }

    /// Advance past invalid tokens inside a delimited construct until reaching
    /// `closing`, `Eof`, or a token for which `is_item_start` holds, always
    /// guaranteeing forward progress past `before_index`.
    #[cold]
    #[inline(never)]
    fn recover_until<F>(&mut self, before_index: usize, closing: TokenKind, mut is_item_start: F)
    where
        F: FnMut(&mut Self) -> bool,
    {
        if self.token_index() == before_index && !self.at(closing) && !self.at(TokenKind::Eof) {
            self.advance();
        }
        while !self.at(closing) && !self.at(TokenKind::Eof) {
            if is_item_start(self) {
                break;
            }
            self.advance();
        }
    }

    /// Skip tokens until the matching closing delimiter when recursion limit is exceeded.
    #[cold]
    #[inline(never)]
    fn skip_balanced(&mut self, open: TokenKind, close: TokenKind) {
        let mut depth = 1usize;
        while !self.at(TokenKind::Eof) && depth > 0 {
            if self.current.kind == open {
                depth += 1;
                self.advance();
            } else if self.current.kind == close {
                depth -= 1;
                self.advance();
            } else {
                self.advance();
            }
        }
    }
}

fn is_value_start(parser: &mut Parser<'_>) -> bool {
    matches!(
        parser.current.kind,
        TokenKind::Dollar
            | TokenKind::Int
            | TokenKind::Float
            | TokenKind::String
            | TokenKind::BlockString
            | TokenKind::Name
            | TokenKind::BracketL
            | TokenKind::BraceL
    )
}

fn is_top_level_keyword(s: &[u8]) -> bool {
    matches!(
        s,
        b"query"
            | b"mutation"
            | b"subscription"
            | b"fragment"
            | b"schema"
            | b"scalar"
            | b"type"
            | b"interface"
            | b"union"
            | b"enum"
            | b"input"
            | b"directive"
            | b"extend"
    )
}

fn is_describable_keyword(s: &[u8]) -> bool {
    matches!(
        s,
        b"schema"
            | b"scalar"
            | b"type"
            | b"interface"
            | b"union"
            | b"enum"
            | b"input"
            | b"directive"
            | b"query"
            | b"mutation"
            | b"subscription"
            | b"fragment"
    )
}
