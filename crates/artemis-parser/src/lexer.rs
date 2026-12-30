//! Zero-copy GraphQL lexer implementing the current GraphQL specification draft.

use std::borrow::Cow;
use std::fmt;

use crate::diagnostics::Diagnostics;
use crate::error::{ParseError, ParseErrorKind};
use crate::simd::{
    scan_ascii_string_safe, scan_until_block_special, scan_until_line_terminator,
    scan_until_quote_or_backslash,
};
use crate::span::{LineCursor, Span};

/// A lexical error, built only if someone will read it.
///
/// `None` means the lexer met an error but was told not to build it: the
/// parser's error list is full (`spec/Diagnostics.tla`), or the string literal
/// it is in already holds its first error (`spec/StringScan.tla`). Building a
/// [`ParseError`] computes its [`crate::SourceLocation`] by scanning the source, so
/// building errors nobody reads made error-heavy documents quadratic.
type LexError = Option<Box<ParseError>>;

/// Returned by [`Lexer::skip_comment`] when `max_comments` is exceeded.
/// The stream is aborted and `span` covers the `#`.
struct CommentLimitError {
    err: LexError,
    span: Span,
}

/// The syntactic kind of a GraphQL token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenKind {
    /// `!`
    Bang,
    /// `$`
    Dollar,
    /// `&`
    Amp,
    /// `(`
    ParenL,
    /// `)`
    ParenR,
    /// `...`
    Spread,
    /// `:`
    Colon,
    /// `=`
    Equals,
    /// `@`
    At,
    /// `[`
    BracketL,
    /// `]`
    BracketR,
    /// `{`
    BraceL,
    /// `|`
    Pipe,
    /// `}`
    BraceR,
    /// Identifier (`/[A-Za-z_][A-Za-z0-9_]*/`).
    Name,
    /// Integer literal.
    Int,
    /// Floating-point literal.
    Float,
    /// Single-line string literal (`"..."`).
    String,
    /// Block string literal (`"""..."""`).
    BlockString,
    /// End of input.
    Eof,
}

impl TokenKind {
    /// Return `true` if this token kind is a GraphQL punctuator.
    #[inline]
    pub const fn is_punctuator(self) -> bool {
        matches!(
            self,
            Self::Bang
                | Self::Dollar
                | Self::Amp
                | Self::ParenL
                | Self::ParenR
                | Self::Spread
                | Self::Colon
                | Self::Equals
                | Self::At
                | Self::BracketL
                | Self::BracketR
                | Self::BraceL
                | Self::Pipe
                | Self::BraceR
        )
    }

    /// Return a human-readable representation of this token kind for error messages.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bang => "'!'",
            Self::Dollar => "'$'",
            Self::Amp => "'&'",
            Self::ParenL => "'('",
            Self::ParenR => "')'",
            Self::Spread => "'...'",
            Self::Colon => "':'",
            Self::Equals => "'='",
            Self::At => "'@'",
            Self::BracketL => "'['",
            Self::BracketR => "']'",
            Self::BraceL => "'{'",
            Self::BraceR => "'}'",
            Self::Pipe => "'|'",
            Self::Name => "Name",
            Self::Int => "Int",
            Self::Float => "Float",
            Self::String => "String",
            Self::BlockString => "BlockString",
            Self::Eof => "<EOF>",
        }
    }
}

impl fmt::Display for TokenKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A single lexical token referencing a slice of the original source string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Token<'src> {
    /// Token kind.
    pub kind: TokenKind,
    /// Byte span in the source document.
    pub span: Span,
    /// Raw source slice corresponding to `span`.
    pub text: &'src str,
}

impl<'src> Token<'src> {
    /// Decode the semantic string value of a [`TokenKind::String`] or
    /// [`TokenKind::BlockString`] token.
    ///
    /// For single-line strings without escape sequences and single-line block
    /// strings without escaped triple quotes, this borrows directly from the
    /// source text with zero allocations.
    pub fn decode_string(&self, source: &'src str) -> Result<Cow<'src, str>, ParseError> {
        match self.kind {
            TokenKind::String => decode_single_line_string(self.text, self.span, source),
            TokenKind::BlockString => Ok(decode_block_string(self.text)),
            _ => Err(ParseError::new(
                ParseErrorKind::InvalidSyntax,
                format!("expected string token, found {}", self.kind),
                self.span,
                source,
            )),
        }
    }
}

/// Compact internal token representation without a `&str` slice.
///
/// Storing the `Span` packed into a single `u64` makes `RawToken` a 2-scalar
/// struct (`(TokenKind, u64)`), so rustc passes and returns it in two 64-bit
/// registers (`ScalarPair`) instead of spilling through an `sret` stack slot,
/// while preserving `Option<RawToken>`'s zero-cost niche on `TokenKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawToken {
    pub(crate) kind: TokenKind,
    span_packed: u64,
}

impl RawToken {
    #[inline]
    pub(crate) const fn new(kind: TokenKind, span: Span) -> Self {
        Self {
            kind,
            span_packed: (span.start as u64) | ((span.end as u64) << 32),
        }
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) const fn from_usize(kind: TokenKind, start: usize, end: usize) -> Self {
        Self {
            kind,
            span_packed: (start as u32 as u64) | ((end as u32 as u64) << 32),
        }
    }

    #[inline]
    pub(crate) const fn eof(offset: u32) -> Self {
        Self::new(TokenKind::Eof, Span::empty(offset))
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) const fn span(self) -> Span {
        Span::new(self.span_packed as u32, (self.span_packed >> 32) as u32)
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) const fn start_usize(self) -> usize {
        (self.span_packed as u32) as usize
    }

    #[inline]
    pub(crate) const fn end_usize(self) -> usize {
        (self.span_packed >> 32) as usize
    }
}

// =============================================================================
// Unified Single-Table Byte Classification & Dispatch (256 bytes = 4 cache lines)
// =============================================================================
//
// 0..=12 : single-byte punctuators
// 13     : ignored whitespace & comma (`' '`, `'\t'`, `'\n'`, `'\r'`, `','`)
// 14     : NameStart (`A..=Z`, `a..=z`, `_`)
// 15     : ASCII digit (`0..=9`) — note `(tag & !1) == 14` iff NameContinue!
// 16     : `-` (negative number)
// 17     : `"` (string or block string)
// 18     : `.` (spread `...` or error)
// 19     : `#` (comment)
// 20     : `0xEF` (possible UTF-8 BOM)
// 21     : `'` (single quote error)
// 22     : invalid/unexpected byte

const D_IGNORED: u8 = 13;
const D_NAME: u8 = 14;
const D_DIGIT: u8 = 15;
const D_MINUS: u8 = 16;
const D_QUOTE: u8 = 17;
const D_DOT: u8 = 18;
const D_HASH: u8 = 19;
const D_BOM: u8 = 20;
const D_SQUOTE: u8 = 21;
const D_INVALID: u8 = 22;

const PUNCT_KIND: [TokenKind; 13] = [
    TokenKind::Bang,
    TokenKind::Dollar,
    TokenKind::Amp,
    TokenKind::ParenL,
    TokenKind::ParenR,
    TokenKind::Colon,
    TokenKind::Equals,
    TokenKind::At,
    TokenKind::BracketL,
    TokenKind::BracketR,
    TokenKind::BraceL,
    TokenKind::Pipe,
    TokenKind::BraceR,
];

const PUNCT_TEXT: [&str; 13] = [
    "!", "$", "&", "(", ")", ":", "=", "@", "[", "]", "{", "|", "}",
];

const DISPATCH: [u8; 256] = {
    let mut table = [D_INVALID; 256];
    table[b'!' as usize] = 0;
    table[b'$' as usize] = 1;
    table[b'&' as usize] = 2;
    table[b'(' as usize] = 3;
    table[b')' as usize] = 4;
    table[b':' as usize] = 5;
    table[b'=' as usize] = 6;
    table[b'@' as usize] = 7;
    table[b'[' as usize] = 8;
    table[b']' as usize] = 9;
    table[b'{' as usize] = 10;
    table[b'|' as usize] = 11;
    table[b'}' as usize] = 12;

    table[b' ' as usize] = D_IGNORED;
    table[b'\t' as usize] = D_IGNORED;
    table[b'\n' as usize] = D_IGNORED;
    table[b'\r' as usize] = D_IGNORED;
    table[b',' as usize] = D_IGNORED;

    let mut b = b'A';
    while b <= b'Z' {
        table[b as usize] = D_NAME;
        b += 1;
    }
    let mut b = b'a';
    while b <= b'z' {
        table[b as usize] = D_NAME;
        b += 1;
    }
    table[b'_' as usize] = D_NAME;

    let mut b = b'0';
    while b <= b'9' {
        table[b as usize] = D_DIGIT;
        b += 1;
    }
    table[b'-' as usize] = D_MINUS;

    table[b'"' as usize] = D_QUOTE;
    table[b'.' as usize] = D_DOT;
    table[b'#' as usize] = D_HASH;
    table[0xEF] = D_BOM;
    table[b'\'' as usize] = D_SQUOTE;
    table
};

/// Bytes that can be scanned unconditionally inside a single-line string literal.
///
/// Per GraphQL §2.10.4 (`StringCharacter`), every `SourceCharacter` (any
/// Unicode scalar value) except `"`, `\`, and `LineTerminator` (`\n`, `\r`)
/// may appear unescaped inside a single-line string.
const STRING_SAFE: [bool; 256] = {
    let mut table = [true; 256];
    table[b'"' as usize] = false;
    table[b'\\' as usize] = false;
    table[b'\n' as usize] = false;
    table[b'\r' as usize] = false;
    table
};

/// Streaming lexer for GraphQL source text.
///
/// The lexer skips ignored tokens (Unicode BOM, whitespace, line terminators,
/// commas, and comments) and yields tokens along with any lexical errors
/// encountered while advancing.
#[derive(Debug, Clone)]
pub struct Lexer<'src> {
    source: &'src str,
    bytes: &'src [u8],
    pos: usize,
    comment_count: usize,
    max_comments: usize,
    /// Cached line boundary from the most recent lexical error so subsequent
    /// errors in source order compute their [`crate::SourceLocation`]
    /// incrementally instead of rescanning from byte 0.
    err_cursor: LineCursor,
}

impl<'src> Lexer<'src> {
    /// Create a new lexer positioned at the start of `source`.
    #[inline]
    pub const fn new(source: &'src str) -> Self {
        Self {
            source,
            bytes: source.as_bytes(),
            pos: 0,
            comment_count: 0,
            max_comments: usize::MAX,
            err_cursor: LineCursor::new(),
        }
    }

    /// Set the maximum number of `#` comments allowed before aborting lexing.
    #[inline]
    pub const fn max_comments(mut self, max_comments: usize) -> Self {
        self.max_comments = max_comments;
        self
    }

    /// Return the number of `#` comments encountered so far.
    #[inline]
    pub const fn comment_count(&self) -> usize {
        self.comment_count
    }

    /// Return the underlying source string.
    #[inline]
    pub const fn source(&self) -> &'src str {
        self.source
    }

    /// Return the current byte offset of the lexer.
    #[inline]
    pub const fn position(&self) -> usize {
        self.pos
    }

    /// Build a lexical error if `report` is `true`, else return `None` without
    /// building it (see [`LexError`]).
    #[cold]
    #[inline(never)]
    fn error_if<M: Into<String>>(
        &mut self,
        report: bool,
        kind: ParseErrorKind,
        span: Span,
        message: impl FnOnce() -> M,
    ) -> LexError {
        if report {
            let location = self.err_cursor.location(self.source, span.start_usize());
            Some(Box::new(ParseError {
                kind,
                message: message().into(),
                span,
                location,
            }))
        } else {
            None
        }
    }

    /// Advance and return the next token or a lexical error.
    ///
    /// Once the end of input is reached, subsequent calls continue returning
    /// `Ok(Token { kind: TokenKind::Eof, .. })`.
    #[inline]
    pub fn next_token(&mut self) -> Result<Token<'src>, ParseError> {
        let bytes = self.bytes;
        let len = bytes.len();
        let mut pos = self.pos;

        loop {
            let Some((next_pos, tag)) = skip_ignored(bytes, pos) else {
                self.pos = len;
                let eof = Span::from_usize(len, len);
                return Ok(Token {
                    kind: TokenKind::Eof,
                    span: eof,
                    text: "",
                });
            };
            pos = next_pos;

            if tag < 13 {
                let start = pos;
                pos += 1;
                self.pos = pos;
                return Ok(Token {
                    kind: PUNCT_KIND[tag as usize],
                    span: Span::from_usize(start, pos),
                    text: PUNCT_TEXT[tag as usize],
                });
            }
            if tag == D_NAME {
                let start = pos;
                pos += 1;
                while pos < len && (DISPATCH[bytes[pos] as usize] & !1) == D_NAME {
                    pos += 1;
                }
                self.pos = pos;
                return Ok(Token {
                    kind: TokenKind::Name,
                    span: Span::from_usize(start, pos),
                    text: &self.source[start..pos],
                });
            }
            if tag == D_HASH {
                self.pos = pos;
                if let Err(limit) = self.skip_comment(true) {
                    return Err(reported(limit.err));
                }
                pos = self.pos;
                continue;
            }
            if tag == D_BOM && pos + 2 < len && bytes[pos + 1] == 0xBB && bytes[pos + 2] == 0xBF {
                pos += 3;
                continue;
            }

            self.pos = pos;
            let (kind, span) = self.lex_other(pos, tag, true).map_err(reported)?;
            let text = if kind == TokenKind::Spread {
                "..."
            } else {
                &self.source[span.to_range()]
            };
            return Ok(Token { kind, span, text });
        }
    }

    /// Fast internal token scanner used by [`crate::parser::Parser`].
    ///
    /// Caller guarantees `source.len() <= u32::MAX as usize`. Returns a 2-scalar
    /// [`RawToken`] in registers, skipping `&str` slice validation, updating
    /// `token_count`, enforcing `token_limit`, and raising any lexical errors
    /// in `diag` (built only if `diag` will keep them).
    ///
    /// The hot path handles ignored whitespace/commas, single-byte punctuators,
    /// `Name`s, and natural EOF as a leaf routine with no stack frame or
    /// callee-saved register spills, tail-calling [`Self::next_parser_token_slow`]
    /// for literals, comments, BOM, errors, and token-limit aborts.
    ///
    /// Stream lifecycle (model-checked in `spec/TokenStream.tla`): the stream is
    /// *live* while `pos < len` and *ended* once `pos >= len`. Every EOF this
    /// returns — natural end, token-limit abort, or comment-limit abort — leaves
    /// the lexer ended, so EOF is absorbing: later calls return EOF, count no
    /// tokens, and record no errors. EOF is never counted in `token_count`.
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn next_parser_token(
        &mut self,
        diag: &mut Diagnostics,
        token_count: &mut usize,
        token_limit: usize,
    ) -> RawToken {
        let bytes = self.bytes;
        let len = bytes.len();
        let Some((mut pos, tag)) = skip_ignored(bytes, self.pos) else {
            self.pos = len;
            return RawToken::from_usize(TokenKind::Eof, len, len);
        };

        if tag < 13 {
            let count = *token_count;
            if count >= token_limit {
                return self.token_limit_exceeded(
                    diag,
                    token_limit,
                    Span::new(pos as u32, (pos + 1) as u32),
                );
            }
            *token_count = count + 1;
            let start = pos;
            pos += 1;
            self.pos = pos;
            return RawToken::from_usize(PUNCT_KIND[tag as usize], start, pos);
        }
        if tag == D_NAME {
            let start = pos;
            pos += 1;
            while pos < len && (DISPATCH[bytes[pos] as usize] & !1) == D_NAME {
                pos += 1;
            }
            let count = *token_count;
            if count >= token_limit {
                return self.token_limit_exceeded(
                    diag,
                    token_limit,
                    Span::new(start as u32, pos as u32),
                );
            }
            *token_count = count + 1;
            self.pos = pos;
            return RawToken::from_usize(TokenKind::Name, start, pos);
        }

        self.next_parser_token_slow(diag, token_count, token_limit, pos, tag)
    }

    #[inline(never)]
    #[allow(clippy::cast_possible_truncation)]
    fn next_parser_token_slow(
        &mut self,
        diag: &mut Diagnostics,
        token_count: &mut usize,
        token_limit: usize,
        mut pos: usize,
        mut tag: u8,
    ) -> RawToken {
        let bytes = self.bytes;
        let len = bytes.len();

        // Skip ignored bytes, then return if the next token is EOF or one the
        // hot path handles; otherwise fall through with `pos`/`tag` updated.
        //
        // Expanded separately after a comment and at the loop tail, with
        // explicit exits rather than `skip_ignored`: merging the two, or
        // routing the exits through an `Option`, costs 10% or more in cycles
        // on comment-heavy documents.
        macro_rules! resume_after_ignored {
            () => {
                if pos >= len {
                    self.pos = pos;
                    return RawToken::from_usize(TokenKind::Eof, pos, pos);
                }
                tag = DISPATCH[bytes[pos] as usize];
                if tag == D_IGNORED {
                    loop {
                        pos += 1;
                        if pos >= len {
                            self.pos = pos;
                            return RawToken::from_usize(TokenKind::Eof, pos, pos);
                        }
                        tag = DISPATCH[bytes[pos] as usize];
                        if tag != D_IGNORED {
                            break;
                        }
                    }
                }
                if tag < 13 || tag == D_NAME {
                    self.pos = pos;
                    return self.next_parser_token(diag, token_count, token_limit);
                }
            };
        }

        loop {
            if tag == D_BOM && pos + 2 < len && bytes[pos + 1] == 0xBB && bytes[pos + 2] == 0xBF {
                pos += 3;
            } else {
                self.pos = pos;
                let report = diag.wants();
                if tag == D_HASH {
                    match self.skip_comment(report) {
                        Ok(()) => {
                            pos = self.pos;
                            resume_after_ignored!();
                            continue;
                        }
                        Err(limit) => {
                            diag.record(limit.err);
                            return RawToken::new(TokenKind::Eof, limit.span);
                        }
                    }
                }

                match self.lex_other(pos, tag, report) {
                    Ok((kind, span)) => {
                        if *token_count >= token_limit {
                            return self.token_limit_exceeded(diag, token_limit, span);
                        }
                        *token_count += 1;
                        return RawToken::new(kind, span);
                    }
                    Err(err) => {
                        diag.record(err);
                        pos = self.pos;
                    }
                }
            }

            resume_after_ignored!();
        }
    }

    /// Abort the stream: record `TokenLimitExceeded` once and move to the end
    /// of input, so every later pull returns a natural EOF without re-lexing
    /// (and re-reporting) the offending token. See `spec/TokenStream.tla`.
    #[cold]
    #[inline(never)]
    fn token_limit_exceeded(
        &mut self,
        diag: &mut Diagnostics,
        limit: usize,
        span: Span,
    ) -> RawToken {
        self.pos = self.bytes.len();
        let source = self.source;
        let cursor = &mut self.err_cursor;
        diag.raise(|| ParseError {
            kind: ParseErrorKind::TokenLimitExceeded,
            message: format!("document contains more than {limit} tokens; parsing aborted"),
            span,
            location: cursor.location(source, span.start_usize()),
        });
        RawToken::eof(span.start)
    }

    #[inline]
    fn lex_other(
        &mut self,
        pos: usize,
        tag: u8,
        report: bool,
    ) -> Result<(TokenKind, Span), LexError> {
        let bytes = self.bytes;
        let len = bytes.len();
        match tag {
            D_DIGIT | D_MINUS => self.lex_number(pos, report),
            D_QUOTE => {
                if pos + 2 < len && bytes[pos + 1] == b'"' && bytes[pos + 2] == b'"' {
                    self.lex_block_string(pos, report)
                } else {
                    self.lex_string(pos, report)
                }
            }
            D_DOT => {
                if pos + 2 < len && bytes[pos + 1] == b'.' && bytes[pos + 2] == b'.' {
                    self.pos = pos + 3;
                    Ok((TokenKind::Spread, Span::from_usize(pos, self.pos)))
                } else {
                    self.lex_dot_error(pos, report)
                }
            }
            D_SQUOTE => {
                self.pos = pos + 1;
                self.lex_single_quote_error(pos, report)
            }
            _ => self.lex_unexpected_char(pos, report),
        }
    }

    #[inline(never)]
    fn skip_comment(&mut self, report: bool) -> Result<(), CommentLimitError> {
        let bytes = self.bytes;
        let len = bytes.len();
        let comment_start = self.pos;
        if self.comment_count >= self.max_comments {
            let limit = self.max_comments;
            self.pos = len;
            let span = Span::from_usize(comment_start, comment_start + 1);
            let err = self.error_if(report, ParseErrorKind::CommentLimitExceeded, span, || {
                format!("document contains more than {limit} comments; parsing aborted")
            });
            return Err(CommentLimitError { err, span });
        }
        self.comment_count += 1;
        self.pos = scan_until_line_terminator(bytes, comment_start + 1);
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn lex_dot_error(&mut self, start: usize, report: bool) -> Result<(TokenKind, Span), LexError> {
        if self.bytes.get(start..start + 2) == Some(b"..") {
            self.pos = start + 2;
            Err(self.error_if(
                report,
                ParseErrorKind::UnexpectedCharacter,
                Span::from_usize(start, self.pos),
                || "unexpected \"..\", did you mean \"...\"?",
            ))
        } else if self.bytes.get(start + 1).is_some_and(u8::is_ascii_digit) {
            self.pos = start + 1;
            Err(self.error_if(
                report,
                ParseErrorKind::InvalidNumber,
                Span::from_usize(start, self.pos),
                || "invalid number, expected digit before '.'",
            ))
        } else {
            self.pos = start + 1;
            Err(self.error_if(
                report,
                ParseErrorKind::UnexpectedCharacter,
                Span::from_usize(start, self.pos),
                || "unexpected character '.'",
            ))
        }
    }

    #[cold]
    #[inline(never)]
    fn lex_single_quote_error(
        &mut self,
        start: usize,
        report: bool,
    ) -> Result<(TokenKind, Span), LexError> {
        Err(self.error_if(
            report,
            ParseErrorKind::UnexpectedCharacter,
            Span::from_usize(start, start + 1),
            || "unexpected single quote character ('), did you mean to use a double quote (\")?",
        ))
    }

    #[cold]
    #[inline(never)]
    fn lex_unexpected_char(
        &mut self,
        start: usize,
        report: bool,
    ) -> Result<(TokenKind, Span), LexError> {
        let ch = self.source[start..].chars().next().unwrap_or('\0');
        self.pos = start + ch.len_utf8();
        Err(self.error_if(
            report,
            ParseErrorKind::UnexpectedCharacter,
            Span::from_usize(start, self.pos),
            || format!("unexpected character {}", format_char_for_error(ch)),
        ))
    }

    /// Scan an `IntValue` or `FloatValue` starting at `start`.
    fn lex_number(&mut self, start: usize, report: bool) -> Result<(TokenKind, Span), LexError> {
        let bytes = self.bytes;
        let len = bytes.len();
        let mut pos = start;
        let mut is_float = false;

        if pos < len && bytes[pos] == b'-' {
            pos += 1;
        }

        if pos >= len || !bytes[pos].is_ascii_digit() {
            self.pos = pos;
            return Err(self.error_if(
                report,
                ParseErrorKind::InvalidNumber,
                Span::from_usize(pos, (pos + 1).min(len)),
                || "invalid number, expected digit after '-'",
            ));
        }

        if bytes[pos] == b'0' {
            pos += 1;
            if pos < len && bytes[pos].is_ascii_digit() {
                let err_pos = pos;
                while pos < len && bytes[pos].is_ascii_digit() {
                    pos += 1;
                }
                self.pos = pos;
                return Err(self.error_if(
                    report,
                    ParseErrorKind::InvalidNumber,
                    Span::from_usize(err_pos, pos),
                    || "invalid number, unexpected digit after '0'",
                ));
            }
        } else {
            pos += 1;
            while pos < len && bytes[pos].is_ascii_digit() {
                pos += 1;
            }
        }

        // FractionalPart: `.` Digit+
        if pos < len && bytes[pos] == b'.' {
            is_float = true;
            pos += 1;
            if pos >= len || !bytes[pos].is_ascii_digit() {
                self.pos = pos;
                return Err(self.error_if(
                    report,
                    ParseErrorKind::InvalidNumber,
                    Span::from_usize(pos, (pos + 1).min(len)),
                    || "invalid number, expected digit after '.'",
                ));
            }
            pos += 1;
            while pos < len && bytes[pos].is_ascii_digit() {
                pos += 1;
            }
        }

        // ExponentPart: (`e` | `E`) (`+` | `-`)? Digit+
        if pos < len && matches!(bytes[pos], b'e' | b'E') {
            is_float = true;
            pos += 1;
            if pos < len && matches!(bytes[pos], b'+' | b'-') {
                pos += 1;
            }
            if pos >= len || !bytes[pos].is_ascii_digit() {
                self.pos = pos;
                return Err(self.error_if(
                    report,
                    ParseErrorKind::InvalidNumber,
                    Span::from_usize(pos, (pos + 1).min(len)),
                    || "invalid number, expected digit in exponent",
                ));
            }
            pos += 1;
            while pos < len && bytes[pos].is_ascii_digit() {
                pos += 1;
            }
        }

        // Spec lookahead restriction: numbers cannot be immediately followed by
        // NameStart or `.`.
        if pos < len && (is_name_start(bytes[pos]) || bytes[pos] == b'.') {
            let bad = bytes[pos] as char;
            let err_start = pos;
            pos += 1;
            self.pos = pos;
            return Err(self.error_if(
                report,
                ParseErrorKind::InvalidNumber,
                Span::from_usize(err_start, pos),
                || {
                    format!(
                        "invalid number, unexpected character '{bad}' immediately following number"
                    )
                },
            ));
        }

        self.pos = pos;
        let kind = if is_float {
            TokenKind::Float
        } else {
            TokenKind::Int
        };
        Ok((kind, Span::from_usize(start, pos)))
    }

    /// Scan a single-line string literal `"..."` starting at `start`, validating
    /// escape sequences.
    #[inline]
    fn lex_string(&mut self, start: usize, report: bool) -> Result<(TokenKind, Span), LexError> {
        let bytes = self.bytes;
        let len = bytes.len();
        let mut pos = scan_ascii_string_safe(bytes, start + 1); // opening '"'

        while pos < len && STRING_SAFE[bytes[pos] as usize] {
            pos += 1;
        }
        if pos < len && bytes[pos] == b'"' {
            pos += 1;
            self.pos = pos;
            return Ok((TokenKind::String, Span::from_usize(start, pos)));
        }

        self.pos = pos;
        self.lex_string_slow(start, report)
    }

    /// Finish a single-line string that the fast path could not: one with an
    /// escape or no closing quote on its line.
    ///
    /// One [`StringScan`] value holds the literal's state and
    /// [`string_scan_transition`] decides every event (`spec/StringScan.tla`).
    /// An event's error is built only while the scan is `Clean`; once poisoned,
    /// the literal reports its first error and later ones are not built.
    #[cold]
    #[inline(never)]
    fn lex_string_slow(
        &mut self,
        start: usize,
        report: bool,
    ) -> Result<(TokenKind, Span), LexError> {
        let bytes = self.bytes;
        let len = bytes.len();
        let mut literal = StringScan::Clean;

        loop {
            // Each arm consumes input, then names the event and its error. The
            // error is built (by `self.error_if`) only if `literal.builds(..)`.
            let (event, err) = if self.pos >= len {
                let span = Span::from_usize(self.pos, self.pos);
                let err = self.error_if(
                    literal.builds(report),
                    ParseErrorKind::UnterminatedString,
                    span,
                    || "unterminated string literal",
                );
                (ScanEvent::End, err)
            } else {
                match bytes[self.pos] {
                    b'"' => {
                        self.pos += 1;
                        (ScanEvent::Close, None)
                    }
                    b'\n' | b'\r' => {
                        let span = Span::from_usize(self.pos, self.pos);
                        let err = self.error_if(
                            literal.builds(report),
                            ParseErrorKind::UnterminatedString,
                            span,
                            || "unterminated string literal",
                        );
                        (ScanEvent::End, err)
                    }
                    b'\\' => match self.validate_string_escape(literal.builds(report)) {
                        EscapeOutcome::Continue => continue,
                        EscapeOutcome::Error(err) => (ScanEvent::Error, err),
                        EscapeOutcome::Unterminated(err) => (ScanEvent::End, err),
                    },
                    _ => {
                        self.pos += 1;
                        while self.pos < len && STRING_SAFE[bytes[self.pos] as usize] {
                            self.pos += 1;
                        }
                        continue;
                    }
                }
            };

            match string_scan_transition(literal.phase(), event) {
                ScanStep::Scan(ScanPhase::Clean) => {}
                ScanStep::Scan(ScanPhase::Poisoned) => {
                    if let StringScan::Clean = literal {
                        literal = StringScan::Poisoned(err);
                    }
                }
                ScanStep::Accept => {
                    return Ok((TokenKind::String, Span::from_usize(start, self.pos)));
                }
                ScanStep::Reject => {
                    return Err(match literal {
                        StringScan::Clean => err,
                        StringScan::Poisoned(first) => first,
                    });
                }
            }
        }
    }

    /// Validate a single escape sequence starting at `\`.
    fn validate_string_escape(&mut self, report: bool) -> EscapeOutcome {
        let esc_start = self.pos;
        self.pos += 1;
        if self.pos >= self.bytes.len() || matches!(self.bytes[self.pos], b'\n' | b'\r') {
            return EscapeOutcome::Unterminated(self.error_if(
                report,
                ParseErrorKind::UnterminatedString,
                Span::from_usize(self.pos, self.pos),
                || "unterminated string literal",
            ));
        }

        match self.bytes[self.pos] {
            b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {
                self.pos += 1;
                EscapeOutcome::Continue
            }
            b'u' => {
                self.pos += 1;
                match self.validate_unicode_escape(esc_start, report) {
                    Ok(()) => EscapeOutcome::Continue,
                    Err(err) => EscapeOutcome::Error(err),
                }
            }
            _ => {
                let ch = self.source[self.pos..].chars().next().unwrap_or('\0');
                self.pos += ch.len_utf8();
                EscapeOutcome::Error(self.error_if(
                    report,
                    ParseErrorKind::InvalidEscape,
                    Span::from_usize(esc_start, self.pos),
                    || format!("invalid escape sequence '\\{ch}'"),
                ))
            }
        }
    }

    /// Validate a `\uXXXX` (including surrogate pairs) or `\u{...}` escape
    /// sequence positioned immediately after `\u`.
    fn validate_unicode_escape(&mut self, esc_start: usize, report: bool) -> Result<(), LexError> {
        let bytes = self.bytes;
        let len = bytes.len();

        if self.pos < len && bytes[self.pos] == b'{' {
            self.pos += 1;
            let digits_start = self.pos;
            let mut value: u32 = 0;
            let mut overflow = false;

            while self.pos < len
                && let Some(d) = try_hex_digit(bytes[self.pos])
            {
                if value > 0x0010_FFFF {
                    overflow = true;
                } else {
                    value = (value << 4) | d;
                }
                self.pos += 1;
            }

            if self.pos >= len || bytes[self.pos] != b'}' {
                return Err(self.error_if(
                    report,
                    ParseErrorKind::InvalidEscape,
                    Span::from_usize(esc_start, self.pos),
                    || "invalid Unicode escape sequence, expected '}'",
                ));
            }
            let digits_end = self.pos;
            self.pos += 1; // consume '}'

            if digits_start == digits_end || overflow || char::from_u32(value).is_none() {
                let source = self.source;
                let end = self.pos;
                return Err(self.error_if(
                    report,
                    ParseErrorKind::InvalidEscape,
                    Span::from_usize(esc_start, end),
                    || {
                        format!(
                            "invalid Unicode escape sequence '{}'",
                            &source[esc_start..end]
                        )
                    },
                ));
            }
            return Ok(());
        }

        // Fixed-width \uXXXX
        let Some(code_unit) = self.read_hex4() else {
            return Err(self.error_if(
                report,
                ParseErrorKind::InvalidEscape,
                Span::from_usize(esc_start, self.pos),
                || "invalid Unicode escape sequence, expected 4 hex digits",
            ));
        };

        if (0xD800..=0xDBFF).contains(&code_unit) {
            // High surrogate: must be followed by \uYYYY low surrogate.
            if self.bytes.get(self.pos..self.pos + 2) == Some(b"\\u") {
                let saved = self.pos;
                self.pos += 2;
                if let Some(low) = self.read_hex4()
                    && (0xDC00..=0xDFFF).contains(&low)
                {
                    return Ok(());
                }
                self.pos = saved;
            }
            return Err(self.error_if(
                report,
                ParseErrorKind::InvalidEscape,
                Span::from_usize(esc_start, self.pos),
                || format!("unpaired high surrogate '\\u{code_unit:04X}'"),
            ));
        }

        if (0xDC00..=0xDFFF).contains(&code_unit) {
            return Err(self.error_if(
                report,
                ParseErrorKind::InvalidEscape,
                Span::from_usize(esc_start, self.pos),
                || format!("unpaired low surrogate '\\u{code_unit:04X}'"),
            ));
        }

        Ok(())
    }

    /// Read exactly 4 ASCII hex digits. Does not consume non-hex bytes on failure.
    fn read_hex4(&mut self) -> Option<u32> {
        let bytes = self.bytes;
        if self.pos + 4 > bytes.len() {
            return None;
        }
        let mut value = 0u32;
        for i in 0..4 {
            let Some(d) = try_hex_digit(bytes[self.pos + i]) else {
                self.pos += i;
                return None;
            };
            value = (value << 4) | d;
        }
        self.pos += 4;
        Some(value)
    }

    /// Scan a block string literal `"""..."""` starting at `start`.
    #[inline(never)]
    fn lex_block_string(
        &mut self,
        start: usize,
        report: bool,
    ) -> Result<(TokenKind, Span), LexError> {
        let bytes = self.bytes;
        let len = bytes.len();
        let mut pos = start + 3; // opening `"""`

        while pos < len {
            pos = scan_until_quote_or_backslash(bytes, pos);
            if pos >= len {
                break;
            }
            if bytes[pos] == b'"' {
                if pos + 2 < len && bytes[pos + 1] == b'"' && bytes[pos + 2] == b'"' {
                    pos += 3;
                    self.pos = pos;
                    return Ok((TokenKind::BlockString, Span::from_usize(start, pos)));
                }
                pos += 1;
            } else if pos + 3 < len
                && bytes[pos + 1] == b'"'
                && bytes[pos + 2] == b'"'
                && bytes[pos + 3] == b'"'
            {
                pos += 4;
            } else {
                pos += 1;
            }
        }

        self.pos = pos;
        self.unterminated_block_string(pos, report)
    }

    #[cold]
    #[inline(never)]
    fn unterminated_block_string(
        &mut self,
        pos: usize,
        report: bool,
    ) -> Result<(TokenKind, Span), LexError> {
        let span = Span::from_usize(pos, pos);
        Err(self.error_if(
            report,
            ParseErrorKind::UnterminatedString,
            span,
            || "unterminated block string literal",
        ))
    }
}

/// Decode a validated single-line GraphQL string literal (including outer quotes).
pub(crate) fn decode_single_line_string<'src>(
    raw: &'src str,
    span: Span,
    source: &'src str,
) -> Result<Cow<'src, str>, ParseError> {
    let inner = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .ok_or_else(|| {
            ParseError::new(
                ParseErrorKind::UnterminatedString,
                "unterminated string literal",
                span,
                source,
            )
        })?;

    // Fast path: no escape sequences at all.
    if !inner.as_bytes().contains(&b'\\') {
        return Ok(Cow::Borrowed(inner));
    }

    let bytes = inner.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(inner.len());
    let mut chunk_start = 0usize;
    let mut i = 0usize;

    while i < len {
        if bytes[i] != b'\\' {
            i += 1;
            continue;
        }

        if i > chunk_start {
            out.push_str(&inner[chunk_start..i]);
        }

        let (ch, next_i) = decode_escape(bytes, i + 1, span, source)?;
        out.push(ch);
        i = next_i;
        chunk_start = i;
    }

    if chunk_start < len {
        out.push_str(&inner[chunk_start..]);
    }

    Ok(Cow::Owned(out))
}

fn decode_escape(
    bytes: &[u8],
    mut i: usize,
    span: Span,
    source: &str,
) -> Result<(char, usize), ParseError> {
    let len = bytes.len();
    if i >= len {
        return Err(ParseError::new(
            ParseErrorKind::InvalidEscape,
            "incomplete escape sequence",
            span,
            source,
        ));
    }

    let ch = match bytes[i] {
        b'"' => {
            i += 1;
            '"'
        }
        b'\\' => {
            i += 1;
            '\\'
        }
        b'/' => {
            i += 1;
            '/'
        }
        b'b' => {
            i += 1;
            '\u{0008}'
        }
        b'f' => {
            i += 1;
            '\u{000C}'
        }
        b'n' => {
            i += 1;
            '\n'
        }
        b'r' => {
            i += 1;
            '\r'
        }
        b't' => {
            i += 1;
            '\t'
        }
        b'u' => {
            i += 1;
            return decode_unicode_escape(bytes, i, span, source);
        }
        _ => {
            return Err(ParseError::new(
                ParseErrorKind::InvalidEscape,
                "invalid escape sequence",
                span,
                source,
            ));
        }
    };
    Ok((ch, i))
}

fn decode_unicode_escape(
    bytes: &[u8],
    mut i: usize,
    span: Span,
    source: &str,
) -> Result<(char, usize), ParseError> {
    let invalid =
        |msg: &'static str| ParseError::new(ParseErrorKind::InvalidEscape, msg, span, source);
    let len = bytes.len();
    let code_point = if i < len && bytes[i] == b'{' {
        i += 1;
        let digits_start = i;
        let mut val = 0u32;
        let mut overflow = false;
        while i < len && bytes[i] != b'}' {
            let Some(d) = try_hex_digit(bytes[i]) else {
                return Err(invalid("invalid Unicode escape sequence"));
            };
            if val > 0x0010_FFFF {
                overflow = true;
            } else {
                val = (val << 4) | d;
            }
            i += 1;
        }
        if i >= len || bytes[i] != b'}' {
            return Err(invalid("invalid Unicode escape sequence, expected '}'"));
        }
        if i == digits_start || overflow {
            return Err(invalid("invalid Unicode escape sequence"));
        }
        i += 1; // '}'
        val
    } else {
        let Some(hi) = bytes.get(i..).and_then(try_parse_hex4) else {
            return Err(invalid(
                "invalid Unicode escape sequence, expected 4 hex digits",
            ));
        };
        i += 4;
        if (0xD800..=0xDBFF).contains(&hi) {
            if bytes.get(i..i + 2) != Some(b"\\u") {
                return Err(invalid(
                    "unpaired high surrogate in Unicode escape sequence",
                ));
            }
            i += 2;
            let Some(lo) = bytes.get(i..).and_then(try_parse_hex4) else {
                return Err(invalid("invalid low surrogate in Unicode escape sequence"));
            };
            if !(0xDC00..=0xDFFF).contains(&lo) {
                return Err(invalid(
                    "unpaired high surrogate in Unicode escape sequence",
                ));
            }
            i += 4;
            0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00)
        } else {
            hi
        }
    };

    let ch = char::from_u32(code_point).ok_or_else(|| invalid("invalid Unicode scalar value"))?;
    Ok((ch, i))
}

/// Apply the GraphQL specification `BlockStringValue` dedent and blank-line
/// trimming rules to a slice of lines.
pub fn dedent_block_string_lines<'a>(lines: &[&'a str]) -> Vec<&'a str> {
    if lines.is_empty() {
        return Vec::new();
    }

    let mut common_indent: usize = usize::MAX;
    for &line in lines.iter().skip(1) {
        let indent = leading_whitespace(line);
        if indent < line.len() && indent < common_indent {
            common_indent = indent;
        }
    }
    let common = if common_indent == usize::MAX {
        0
    } else {
        common_indent
    };

    let first = lines
        .iter()
        .position(|line| leading_whitespace(line) < line.len());
    let Some(first) = first else {
        return Vec::new();
    };
    let last = lines
        .iter()
        .rposition(|line| leading_whitespace(line) < line.len())
        .unwrap_or(first);

    let mut out = Vec::with_capacity(last - first + 1);
    for (idx, &line) in lines[first..=last].iter().enumerate() {
        let orig_idx = first + idx;
        if orig_idx > 0 && common > 0 {
            if line.len() >= common {
                out.push(&line[common..]);
            } else {
                out.push("");
            }
        } else {
            out.push(line);
        }
    }
    out
}

/// Decode a GraphQL block string literal (including outer `"""` delimiters)
/// according to the specification `BlockStringValue` algorithm, borrowing when
/// possible to avoid allocations for single-line (and single-non-blank-line
/// formatted) block strings.
pub(crate) fn decode_block_string(raw: &str) -> Cow<'_, str> {
    let inner = raw
        .strip_prefix("\"\"\"")
        .and_then(|s| s.strip_suffix("\"\"\""))
        .unwrap_or(raw);

    let bytes = inner.as_bytes();
    let len = bytes.len();
    if len == 0 {
        return Cow::Borrowed("");
    }

    // Fast vectorized scan (see `crate::simd`) for the first `\n`, `\r`, or `\`.
    let first_special = scan_until_block_special(bytes, 0);
    if first_special >= len {
        // Single line with no backslashes: borrow directly unless all whitespace.
        return if bytes[0] != b' ' && bytes[0] != b'\t' || leading_whitespace(inner) < len {
            Cow::Borrowed(inner)
        } else {
            Cow::Borrowed("")
        };
    }

    if bytes[first_special] == b'\\' {
        let first_nl = scan_until_line_terminator(bytes, first_special + 1);
        if first_nl >= len {
            // Single line with a backslash: only allocate if `\"\"\"` appears.
            if !contains_escaped_triple_quote(&bytes[first_special..]) {
                return if leading_whitespace(inner) < len {
                    Cow::Borrowed(inner)
                } else {
                    Cow::Borrowed("")
                };
            }
            return Cow::Owned(inner.replace("\\\"\"\"", "\"\"\""));
        }
        return decode_multiline_block_string(inner, first_nl, true);
    }

    decode_multiline_block_string(inner, first_special, false)
}

#[inline(never)]
fn decode_multiline_block_string(
    inner: &str,
    first_nl: usize,
    saw_backslash: bool,
) -> Cow<'_, str> {
    const STACK_LINES: usize = 16;

    let mut stack_buf: [&str; STACK_LINES] = [""; STACK_LINES];
    let mut stack_len = 0usize;
    let mut heap_lines: Vec<&str> = Vec::new();
    let saw_backslash = split_block_lines(
        inner,
        first_nl,
        saw_backslash,
        &mut stack_buf,
        &mut stack_len,
        &mut heap_lines,
    );

    let lines: &[&str] = if heap_lines.is_empty() {
        &stack_buf[..stack_len]
    } else {
        &heap_lines
    };

    // Single pass to compute `common_indent` (lines[1..]), `first`, and `last`
    // non-blank line indices.
    let mut first: Option<usize> = if leading_whitespace(lines[0]) < lines[0].len() {
        Some(0)
    } else {
        None
    };
    let mut last = 0usize;
    let mut common_indent = usize::MAX;
    for (idx, &line) in lines.iter().enumerate().skip(1) {
        let indent = leading_whitespace(line);
        if indent < line.len() {
            if indent < common_indent {
                common_indent = indent;
            }
            if first.is_none() {
                first = Some(idx);
            }
            last = idx;
        }
    }

    let Some(first) = first else {
        return Cow::Borrowed("");
    };
    let common = if common_indent == usize::MAX {
        0
    } else {
        common_indent
    };

    // Fast path: formatted single-line block description (`"""\n  ...\n"""`)
    // decodes to a contiguous subslice of `inner` with zero allocations.
    if first == last {
        let line = lines[first];
        let slice = if first > 0 && common > 0 {
            &line[common..]
        } else {
            line
        };
        if !saw_backslash || !contains_escaped_triple_quote(slice.as_bytes()) {
            return Cow::Borrowed(slice);
        }
        return Cow::Owned(slice.replace("\\\"\"\"", "\"\"\""));
    }

    let trimmed = &lines[first..=last];
    Cow::Owned(join_dedented_lines(trimmed, first, common, saw_backslash))
}

#[inline]
fn split_block_lines<'a>(
    inner: &'a str,
    first_nl: usize,
    mut saw_backslash: bool,
    stack_buf: &mut [&'a str; 16],
    stack_len: &mut usize,
    heap_lines: &mut Vec<&'a str>,
) -> bool {
    let bytes = inner.as_bytes();
    let len = bytes.len();

    push_line(&inner[..first_nl], stack_buf, stack_len, heap_lines);
    let mut i = first_nl + 1;
    if bytes[first_nl] == b'\r' && i < len && bytes[i] == b'\n' {
        i += 1;
    }
    let mut start = i;

    while i < len {
        i = if saw_backslash {
            scan_until_line_terminator(bytes, i)
        } else {
            scan_until_block_special(bytes, i)
        };
        if i >= len {
            break;
        }
        match bytes[i] {
            b'\n' => {
                push_line(&inner[start..i], stack_buf, stack_len, heap_lines);
                i += 1;
                start = i;
            }
            b'\r' => {
                push_line(&inner[start..i], stack_buf, stack_len, heap_lines);
                i += 1;
                if i < len && bytes[i] == b'\n' {
                    i += 1;
                }
                start = i;
            }
            _ => {
                // `b'\\'` encountered before any previous backslash.
                saw_backslash = true;
                i += 1;
            }
        }
    }
    push_line(&inner[start..], stack_buf, stack_len, heap_lines);
    saw_backslash
}

fn join_dedented_lines(
    trimmed: &[&str],
    first: usize,
    common: usize,
    saw_backslash: bool,
) -> String {
    let mut total_len = trimmed.len().saturating_sub(1);
    for (idx, &line) in trimmed.iter().enumerate() {
        let orig_idx = first + idx;
        if orig_idx > 0 && common > 0 {
            total_len += line.len().saturating_sub(common);
        } else {
            total_len += line.len();
        }
    }

    let mut out = String::with_capacity(total_len);
    if saw_backslash {
        for (idx, &line) in trimmed.iter().enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            let orig_idx = first + idx;
            let s = if orig_idx > 0 && common > 0 {
                if line.len() >= common {
                    &line[common..]
                } else {
                    ""
                }
            } else {
                line
            };
            push_unescaped_triple_quotes(&mut out, s);
        }
    } else {
        for (idx, &line) in trimmed.iter().enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            let orig_idx = first + idx;
            if orig_idx > 0 && common > 0 {
                if line.len() >= common {
                    out.push_str(&line[common..]);
                }
            } else {
                out.push_str(line);
            }
        }
    }
    out
}

fn push_unescaped_triple_quotes(out: &mut String, s: &str) {
    let bytes = s.as_bytes();
    if !contains_escaped_triple_quote(bytes) {
        out.push_str(s);
        return;
    }
    let len = bytes.len();
    let mut chunk_start = 0usize;
    let mut i = 0usize;
    while i + 3 < len {
        if bytes[i] == b'\\' && bytes[i + 1] == b'"' && bytes[i + 2] == b'"' && bytes[i + 3] == b'"'
        {
            if i > chunk_start {
                out.push_str(&s[chunk_start..i]);
            }
            out.push_str("\"\"\"");
            i += 4;
            chunk_start = i;
        } else {
            i += 1;
        }
    }
    if chunk_start < len {
        out.push_str(&s[chunk_start..]);
    }
}

#[inline]
fn push_line<'a>(
    line: &'a str,
    stack_buf: &mut [&'a str; 16],
    stack_len: &mut usize,
    heap_lines: &mut Vec<&'a str>,
) {
    if heap_lines.is_empty() {
        if *stack_len < stack_buf.len() {
            stack_buf[*stack_len] = line;
            *stack_len += 1;
            return;
        }
        heap_lines.reserve(stack_buf.len() * 2);
        heap_lines.extend_from_slice(&stack_buf[..]);
    }
    heap_lines.push(line);
}

#[inline]
fn contains_escaped_triple_quote(bytes: &[u8]) -> bool {
    if bytes.len() < 4 {
        return false;
    }
    let mut i = 0;
    let limit = bytes.len() - 3;
    while i < limit {
        if bytes[i] == b'\\' && bytes[i + 1] == b'"' && bytes[i + 2] == b'"' && bytes[i + 3] == b'"'
        {
            return true;
        }
        i += 1;
    }
    false
}

enum EscapeOutcome {
    Continue,
    Error(LexError),
    Unterminated(LexError),
}

/// The state of one single-line string literal in [`Lexer::lex_string_slow`]
/// (`spec/StringScan.tla`).
enum StringScan {
    /// No error met yet.
    Clean,
    /// An error met; the literal reports this one, its first.
    Poisoned(LexError),
}

/// [`StringScan`] without its data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanPhase {
    Clean,
    Poisoned,
}

/// What one lexeme of a string literal is, for [`string_scan_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanEvent {
    /// An invalid escape: keep scanning to find the end.
    Error,
    /// The closing `"`.
    Close,
    /// A line terminator, `\` at the end of a line, or the end of input.
    End,
}

/// What [`string_scan_transition`] decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanStep {
    /// Keep scanning in this phase.
    Scan(ScanPhase),
    /// The literal is a valid `String` token.
    Accept,
    /// The literal is invalid: report the first error (the held one if
    /// poisoned, else this event's).
    Reject,
}

impl StringScan {
    #[inline]
    const fn phase(&self) -> ScanPhase {
        match self {
            Self::Clean => ScanPhase::Clean,
            Self::Poisoned(_) => ScanPhase::Poisoned,
        }
    }

    /// Whether this event's error is worth building: only the first error of a
    /// literal is reported (`Builds` in `spec/StringScan.tla`), and only if
    /// the lexer reports errors at all.
    #[inline]
    const fn builds(&self, report: bool) -> bool {
        report && matches!(self, Self::Clean)
    }
}

/// The string-literal transition table (`ScanNext` in `spec/StringScan.tla`).
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
const fn string_scan_transition(phase: ScanPhase, event: ScanEvent) -> ScanStep {
    match phase {
        ScanPhase::Clean => match event {
            ScanEvent::Error => ScanStep::Scan(ScanPhase::Poisoned),
            ScanEvent::Close => ScanStep::Accept,
            ScanEvent::End => ScanStep::Reject,
        },
        ScanPhase::Poisoned => match event {
            ScanEvent::Error => ScanStep::Scan(ScanPhase::Poisoned),
            ScanEvent::Close | ScanEvent::End => ScanStep::Reject,
        },
    }
}

/// Advance `pos` past any ignored bytes (`D_IGNORED`), returning the next
/// non-ignored offset and its dispatch tag, or `None` if EOF is reached.
///
/// The first byte is tested outside the loop: most tokens are preceded by at
/// most one ignored byte, and a single rotated loop costs 6-10% on lexing.
#[inline(always)]
#[allow(clippy::inline_always)]
fn skip_ignored(bytes: &[u8], mut pos: usize) -> Option<(usize, u8)> {
    let mut tag = DISPATCH[usize::from(*bytes.get(pos)?)];
    if tag == D_IGNORED {
        loop {
            pos += 1;
            tag = DISPATCH[usize::from(*bytes.get(pos)?)];
            if tag != D_IGNORED {
                break;
            }
        }
    }
    Some((pos, tag))
}

/// Surface an error from a call site that passed `report = true`
/// ([`Lexer::next_token`]).
#[cold]
#[inline(never)]
fn reported(err: LexError) -> ParseError {
    match err {
        Some(err) => *err,
        None => unreachable!("Lexer::next_token always passes report = true"),
    }
}

#[inline]
fn leading_whitespace(line: &str) -> usize {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
        i += 1;
    }
    i
}

#[inline]
const fn is_name_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

#[inline]
const fn try_hex_digit(b: u8) -> Option<u32> {
    match b {
        b'0'..=b'9' => Some((b - b'0') as u32),
        b'a'..=b'f' => Some((b - b'a' + 10) as u32),
        b'A'..=b'F' => Some((b - b'A' + 10) as u32),
        _ => None,
    }
}

#[inline]
fn try_parse_hex4(bytes: &[u8]) -> Option<u32> {
    let [b0, b1, b2, b3] = *bytes.first_chunk::<4>()?;
    Some(
        (try_hex_digit(b0)? << 12)
            | (try_hex_digit(b1)? << 8)
            | (try_hex_digit(b2)? << 4)
            | try_hex_digit(b3)?,
    )
}

fn format_char_for_error(ch: char) -> String {
    if ch.is_control() {
        format!("U+{:04X}", ch as u32)
    } else {
        format!("'{ch}'")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simd::{
        block_special_mask, lf_or_cr_mask, quote_or_backslash_mask, unsafe_ascii_string_mask,
    };

    #[test]
    fn swar_masks_match_scalar_classification_for_all_bytes_and_lanes() {
        for fill in [0x00u8, 0x20, 0x5F, 0x7F, 0x80, 0xFF] {
            for lane in 0..8 {
                for b in 0u8..=255 {
                    let mut arr = [fill; 8];
                    arr[lane] = b;
                    let w = u64::from_le_bytes(arr);
                    let bit = 1u64 << (lane * 8 + 7);

                    let expected_unsafe_ascii =
                        !((0x20..0x80).contains(&b) && b != b'"' && b != b'\\');
                    assert_eq!(
                        (unsafe_ascii_string_mask(w) & bit) != 0,
                        expected_unsafe_ascii,
                        "unsafe_ascii_string_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );

                    let expected_quote_or_bs = b == b'"' || b == b'\\';
                    assert_eq!(
                        (quote_or_backslash_mask(w) & bit) != 0,
                        expected_quote_or_bs,
                        "quote_or_backslash_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );

                    let expected_lf_or_cr = b == b'\n' || b == b'\r';
                    assert_eq!(
                        (lf_or_cr_mask(w) & bit) != 0,
                        expected_lf_or_cr,
                        "lf_or_cr_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );

                    let expected_block_special = b == b'\n' || b == b'\r' || b == b'\\';
                    assert_eq!(
                        (block_special_mask(w) & bit) != 0,
                        expected_block_special,
                        "block_special_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );
                }
            }
        }
    }

    #[test]
    fn block_string_decode_borrows_and_unescapes_all_paths() {
        // Plain single-line borrows directly.
        let single = decode_block_string("\"\"\"Plain single-line description.\"\"\"");
        assert!(matches!(single, Cow::Borrowed(_)));
        assert_eq!(single, "Plain single-line description.");

        // Single-line with backslash (no escaped triple quote) borrows directly.
        let bs = decode_block_string(r#""""Path C:\Users\demo without triple quote.""""#);
        assert!(matches!(bs, Cow::Borrowed(_)));
        assert_eq!(bs, r"Path C:\Users\demo without triple quote.");

        // Single-line with escaped triple quote allocates and unescapes.
        let single_esc = decode_block_string(r#""""Inline \"""quoted\""" text""""#);
        assert_eq!(single_esc, r#"Inline """quoted""" text"#);

        // Formatted single-line block description borrows directly with zero allocations.
        let formatted_single =
            decode_block_string("\"\"\"\n  Formatted single-line description.\n  \"\"\"");
        assert!(matches!(formatted_single, Cow::Borrowed(_)));
        assert_eq!(formatted_single, "Formatted single-line description.");

        // Formatted single-line with escaped triple quote unescapes cleanly.
        let formatted_esc =
            decode_block_string("\"\"\"\n  Formatted \\\"\"\"quoted\\\"\"\" line.\n\"\"\"");
        assert_eq!(formatted_esc, "Formatted \"\"\"quoted\"\"\" line.");

        // Multi-line with escaped triple quotes at start, middle, adjacent, and CRLF/CR.
        let multi = decode_block_string(
            "\"\"\"\r\n  \\\"\"\"start\r\n  middle \\\"\"\"\\\"\"\" end\r  plain café 🚀 line\r\n\"\"\"",
        );
        assert_eq!(
            multi,
            "\"\"\"start\nmiddle \"\"\"\"\"\" end\nplain café 🚀 line"
        );

        // Blank multi-line block string borrows empty slice.
        let blank = decode_block_string("\"\"\"\n   \n\t\r\n  \"\"\"");
        assert!(matches!(blank, Cow::Borrowed("")));
    }

    #[test]
    fn swar_comment_skip_handles_long_lines_all_endings_and_eof() {
        let src = "# a long comment line exceeding sixteen bytes with café 🚀\n\
                   # second consecutive comment line terminated by CRLF\r\n\
                   # third comment terminated by bare CR\r\
                   foo # trailing comment at EOF without newline";
        let mut lexer = Lexer::new(src);
        let tok = lexer.next_token().expect("name token");
        assert_eq!(tok.kind, TokenKind::Name);
        assert_eq!(tok.text, "foo");
        assert_eq!(lexer.comment_count(), 3);
        let eof = lexer.next_token().expect("eof token");
        assert_eq!(eof.kind, TokenKind::Eof);
        assert_eq!(lexer.comment_count(), 4);
    }

    #[test]
    fn incremental_lexical_error_locations_match_from_offset() {
        use crate::span::SourceLocation;

        let src = "a 'b' ..\r\ncafé ? \"\\z\" 01\rline3 ~\n  \"unterminated\n  foo bar";
        let mut lexer = Lexer::new(src);
        let mut err_count = 0usize;
        loop {
            match lexer.next_token() {
                Ok(tok) if tok.kind == TokenKind::Eof => break,
                Ok(_) => {}
                Err(err) => {
                    err_count += 1;
                    assert_eq!(
                        err.location,
                        SourceLocation::from_offset(src, err.span.start_usize()),
                        "mismatch for error {err:?}"
                    );
                }
            }
        }
        assert!(err_count >= 6);
    }

    #[test]
    fn decode_string_rejects_malformed_unicode_escapes_without_panicking() {
        let malformed = [
            r#""\u""#,
            r#""\u12""#,
            r#""\u123""#,
            r#""\u123g""#,
            r#""\uZZZZ""#,
            r#""\uD800""#,
            r#""\uD800abc""#,
            r#""\uD800\u""#,
            r#""\uD800\u12""#,
            r#""\uD800\u0001""#,
            r#""\uD800\uE000""#,
            r#""\uD800\uD800""#,
            r#""\uD800\u123g""#,
            r#""\uD800\u{DC00}""#,
            r#""\uDC00""#,
            r#""\u{""#,
            r#""\u{}""#,
            r#""\u{1234""#,
            r#""\u{12g4}""#,
            r#""\u{D800}""#,
            r#""\u{110000}""#,
            r#""\u{100000000}""#,
            r#""\u{FFFFFFFFFFFFFFFF}""#,
            r#""prefix\u{1234""#,
        ];

        for raw in malformed {
            let tok = Token {
                kind: TokenKind::String,
                span: Span::from_usize(0, raw.len()),
                text: raw,
            };
            let err = tok
                .decode_string(raw)
                .expect_err(&format!("expected InvalidEscape for {raw}"));
            assert_eq!(
                err.kind,
                ParseErrorKind::InvalidEscape,
                "unexpected error kind for {raw}: {err:?}"
            );
        }

        // Valid Unicode escapes still decode accurately.
        for (raw, expected) in [
            (r#""\u0041""#, "A"),
            (r#""\uD83D\uDE80""#, "🚀"),
            (r#""\u{1F680}""#, "🚀"),
            (r#""\u{0000000041}""#, "A"),
            (r#""a\uD800\uDC00b""#, "a\u{10000}b"),
        ] {
            let tok = Token {
                kind: TokenKind::String,
                span: Span::from_usize(0, raw.len()),
                text: raw,
            };
            assert_eq!(tok.decode_string(raw).unwrap(), expected);
        }
    }
}
