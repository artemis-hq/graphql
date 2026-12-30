//! A strict JSON ([RFC 8259]) decoder producing runtime [`Value`]s.
//!
//! The encoding half lives on [`Value::to_json_string`] and
//! [`ExecutionResponse::to_json_string`](crate::ExecutionResponse::to_json_string);
//! this module is the decoding half, used by transports to read
//! GraphQL-over-HTTP request bodies (`variables`, `extensions`) and by
//! anything else that receives JSON input.
//!
//! Mapping:
//!
//! | JSON | [`Value`] |
//! |---|---|
//! | `null`, `true`, `false` | [`Value::Null`], [`Value::Boolean`] |
//! | number without fraction or exponent that fits `i64` | [`Value::Int`] |
//! | any other number | [`Value::Float`] (must be finite) |
//! | string | [`Value::String`] |
//! | array | [`Value::List`] |
//! | object | [`Value::Object`] (member order kept; a repeated key keeps its first position and its last value) |
//!
//! [`parse_object_members`] decodes an object's members one by one without
//! building the object, for readers that pick out a few known keys.
//!
//! The decoder never produces [`Value::Enum`]. It rejects everything
//! RFC 8259 does not allow (trailing commas, comments, leading zeros, lone
//! surrogates in `\u` escapes, unescaped control characters, trailing
//! content) and limits nesting depth ([`DEFAULT_MAX_NESTING`]) so hostile
//! input cannot exhaust the stack.
//!
//! ```
//! use artemis_core::{Value, json};
//!
//! let value = json::parse(r#"{"id": 1, "tags": ["a", "é"], "price": 9.5}"#).unwrap();
//! assert_eq!(value.as_object().unwrap().get("id"), Some(&Value::Int(1)));
//! assert_eq!(value.to_json_string(), r#"{"id":1,"tags":["a","é"],"price":9.5}"#);
//!
//! let err = json::parse("[1, 2,]").unwrap_err();
//! assert_eq!(err.offset(), 6);
//! ```
//!
//! [RFC 8259]: https://www.rfc-editor.org/rfc/rfc8259

use std::borrow::Cow;
use std::fmt;

use crate::map::OrderedMap;
use crate::value::Value;

/// Default maximum nesting depth of arrays and objects accepted by [`parse`].
pub const DEFAULT_MAX_NESTING: usize = 128;

/// A JSON syntax error: what went wrong and the byte offset where it was
/// detected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonError {
    message: &'static str,
    offset: usize,
}

impl JsonError {
    const fn new(message: &'static str, offset: usize) -> Self {
        Self { message, offset }
    }

    /// A short description of the error (without the position).
    pub const fn message(&self) -> &'static str {
        self.message
    }

    /// Byte offset into the input where the error was detected.
    pub const fn offset(&self) -> usize {
        self.offset
    }
}

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at byte {}", self.message, self.offset)
    }
}

impl std::error::Error for JsonError {}

/// Parse a complete JSON text into a [`Value`], allowing
/// [`DEFAULT_MAX_NESTING`] levels of nesting.
pub fn parse(input: &str) -> Result<Value, JsonError> {
    parse_with_max_depth(input, DEFAULT_MAX_NESTING)
}

/// Parse UTF-8 bytes (e.g. an HTTP body) into a [`Value`], allowing
/// [`DEFAULT_MAX_NESTING`] levels of nesting.
pub fn parse_slice(input: &[u8]) -> Result<Value, JsonError> {
    match std::str::from_utf8(input) {
        Ok(s) => parse(s),
        Err(e) => Err(JsonError::new("invalid UTF-8", e.valid_up_to())),
    }
}

/// Parse a complete JSON text into a [`Value`], allowing at most
/// `max_depth` nested arrays/objects (`0` accepts only scalars).
pub fn parse_with_max_depth(input: &str, max_depth: usize) -> Result<Value, JsonError> {
    let mut parser = Parser::new(input, max_depth);
    parser.skip_ws();
    let value = parser.value()?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(parser.err("unexpected trailing characters"));
    }
    Ok(value)
}

/// The top level of a JSON text decoded by [`parse_object_members`].
#[derive(Debug, Clone, PartialEq)]
pub enum TopLevel {
    /// An object: its members were passed to the callback.
    Object,
    /// Any other value (an array, a string, …), returned whole.
    Other(Value),
}

/// Parse UTF-8 bytes whose top level is expected to be an object, passing
/// each member's key and decoded value to `member` instead of building the
/// object.
///
/// This is for readers that pick a few known members out of a document
/// (like a GraphQL-over-HTTP body's `query`, `operationName`, `variables`
/// and `extensions`): the top-level object is never built and keys without
/// escapes are never copied. Values are decoded as by [`parse_slice`].
///
/// Members are passed in document order, each occurrence of a repeated
/// key included (where [`parse`] keeps the first position and the last
/// value). The whole input is checked: on a syntax error the result is the
/// [`JsonError`] [`parse_slice`] would report, and `member` may already
/// have seen the members before it. When the top level is not an object,
/// `member` is never called and the value is returned as
/// [`TopLevel::Other`]. Nesting is limited to [`DEFAULT_MAX_NESTING`], the
/// top-level object counting as one level.
///
/// ```
/// use artemis_core::json::{self, TopLevel};
/// use artemis_core::Value;
///
/// let mut query = None;
/// let top = json::parse_object_members(br#"{"query": "{ a }", "other": [1]}"#, |key, value| {
///     if key == "query" {
///         query = Some(value);
///     }
/// })
/// .unwrap();
/// assert_eq!(top, TopLevel::Object);
/// assert_eq!(query, Some(Value::from("{ a }")));
///
/// let top = json::parse_object_members(b"[1]", |_, _| unreachable!()).unwrap();
/// assert_eq!(top, TopLevel::Other(Value::List(vec![Value::Int(1)])));
/// ```
pub fn parse_object_members(
    input: &[u8],
    mut member: impl FnMut(&str, Value),
) -> Result<TopLevel, JsonError> {
    let input = match std::str::from_utf8(input) {
        Ok(s) => s,
        Err(e) => return Err(JsonError::new("invalid UTF-8", e.valid_up_to())),
    };
    let mut parser = Parser::new(input, DEFAULT_MAX_NESTING);
    parser.skip_ws();
    let top = if parser.peek() == Some(b'{') {
        parser.object_with(Parser::string_cow, |key, value| member(&key, value))?;
        TopLevel::Object
    } else {
        TopLevel::Other(parser.value()?)
    };
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(parser.err("unexpected trailing characters"));
    }
    Ok(top)
}

impl Value {
    /// Parse JSON text into a [`Value`] (see [`crate::json`]).
    pub fn from_json(input: &str) -> Result<Self, JsonError> {
        parse(input)
    }
}

/// The nesting levels [`Parser`] keeps container size hints for.
const HINT_LEVELS: usize = 8;
/// The largest capacity a hint asks for.
const MAX_HINT: usize = 64;

struct Parser<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    depth_left: usize,
    max_depth: usize,
    /// Per nesting level, the length of the last array (`lists`) and
    /// object (`objects`) closed there: siblings at one level usually
    /// share a shape (a list of input objects), so the next container
    /// starts with that capacity instead of growing to it.
    lists: [u8; HINT_LEVELS],
    objects: [u8; HINT_LEVELS],
}

impl<'a> Parser<'a> {
    const fn new(src: &'a str, max_depth: usize) -> Self {
        Self {
            bytes: src.as_bytes(),
            src,
            pos: 0,
            depth_left: max_depth,
            max_depth,
            lists: [0; HINT_LEVELS],
            objects: [0; HINT_LEVELS],
        }
    }

    #[inline]
    const fn err(&self, message: &'static str) -> JsonError {
        JsonError::new(message, self.pos)
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.peek() {
            self.pos += 1;
        }
    }

    fn value(&mut self) -> Result<Value, JsonError> {
        match self.peek() {
            None => Err(self.err("unexpected end of input")),
            Some(b'{') => self.object(),
            Some(b'[') => self.array(),
            Some(b'"') => self.string().map(Value::String),
            Some(b't') => self.literal(b"true", Value::Boolean(true)),
            Some(b'f') => self.literal(b"false", Value::Boolean(false)),
            Some(b'n') => self.literal(b"null", Value::Null),
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(_) => Err(self.err("expected a JSON value")),
        }
    }

    fn literal(&mut self, word: &'static [u8], value: Value) -> Result<Value, JsonError> {
        if self.bytes[self.pos..].starts_with(word) {
            self.pos += word.len();
            Ok(value)
        } else {
            Err(self.err("invalid literal"))
        }
    }

    fn enter(&mut self) -> Result<(), JsonError> {
        if self.depth_left == 0 {
            return Err(self.err("nesting too deep"));
        }
        self.depth_left -= 1;
        Ok(())
    }

    /// Close the container [`Parser::enter`] opened.
    #[inline]
    const fn leave(&mut self) {
        self.depth_left += 1;
    }

    /// How many containers are open.
    #[inline]
    const fn level(&self) -> usize {
        self.max_depth - self.depth_left
    }

    /// The capacity hint for a container at the current level.
    #[inline]
    fn hint(hints: [u8; HINT_LEVELS], level: usize) -> usize {
        hints.get(level).map_or(0, |&h| usize::from(h))
    }

    /// Record the length of a container closed at `level`.
    #[inline]
    fn record(hints: &mut [u8; HINT_LEVELS], level: usize, len: usize) {
        if let Some(h) = hints.get_mut(level) {
            *h = u8::try_from(len.min(MAX_HINT)).unwrap_or(0);
        }
    }

    fn array(&mut self) -> Result<Value, JsonError> {
        self.enter()?;
        self.pos += 1; // '['
        let level = self.level();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            self.leave();
            Self::record(&mut self.lists, level, 0);
            return Ok(Value::List(Vec::new()));
        }
        let first = self.value()?;
        self.skip_ws();
        match self.peek() {
            Some(b']') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.lists, level, 1);
                return Ok(Value::List(vec![first]));
            }
            Some(b',') => self.pos += 1,
            None => return Err(self.err("unexpected end of input")),
            Some(_) => return Err(self.err("expected ',' or ']'")),
        }
        let hint = Self::hint(self.lists, level);
        let mut items = Vec::with_capacity(if hint >= 2 { hint } else { 4 });
        items.push(first);
        loop {
            self.skip_ws();
            items.push(self.value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                None => return Err(self.err("unexpected end of input")),
                Some(_) => return Err(self.err("expected ',' or ']'")),
            }
        }
        self.leave();
        Self::record(&mut self.lists, level, items.len());
        Ok(Value::List(items))
    }

    fn object(&mut self) -> Result<Value, JsonError> {
        self.enter()?;
        self.pos += 1; // '{'
        let level = self.level();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.leave();
            Self::record(&mut self.objects, level, 0);
            return Ok(Value::Object(OrderedMap::new()));
        }
        if self.peek() != Some(b'"') {
            return Err(if self.peek().is_none() {
                self.err("unexpected end of input")
            } else {
                self.err("expected a string key")
            });
        }
        let first_key = self.string()?;
        self.skip_ws();
        if self.peek() != Some(b':') {
            return Err(self.err("expected ':'"));
        }
        self.pos += 1;
        self.skip_ws();
        let first_val = self.value()?;
        self.skip_ws();
        match self.peek() {
            Some(b'}') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.objects, level, 1);
                let mut map = OrderedMap::with_capacity(1);
                map.push_unique(first_key, first_val);
                return Ok(Value::Object(map));
            }
            Some(b',') => self.pos += 1,
            None => return Err(self.err("unexpected end of input")),
            Some(_) => return Err(self.err("expected ',' or '}'")),
        }
        let hint = Self::hint(self.objects, level);
        let mut map = OrderedMap::with_capacity(if hint >= 2 { hint } else { 4 });
        map.push_unique(first_key, first_val);
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(if self.peek().is_none() {
                    self.err("unexpected end of input")
                } else {
                    self.err("expected a string key")
                });
            }
            let key = self.string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(self.err("expected ':'"));
            }
            self.pos += 1;
            self.skip_ws();
            let value = self.value()?;
            map.insert(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                None => return Err(self.err("unexpected end of input")),
                Some(_) => return Err(self.err("expected ',' or '}'")),
            }
        }
        self.leave();
        Self::record(&mut self.objects, level, map.len());
        Ok(Value::Object(map))
    }

    /// Decode the object at `pos`, passing each member to `member` in
    /// document order, its key decoded by `key`.
    #[inline]
    fn object_with<K>(
        &mut self,
        key: impl Fn(&mut Self) -> Result<K, JsonError>,
        mut member: impl FnMut(K, Value),
    ) -> Result<(), JsonError> {
        self.enter()?;
        self.pos += 1; // '{'
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.leave();
            return Ok(());
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(if self.peek().is_none() {
                    self.err("unexpected end of input")
                } else {
                    self.err("expected a string key")
                });
            }
            let key = key(self)?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(self.err("expected ':'"));
            }
            self.pos += 1;
            self.skip_ws();
            let value = self.value()?;
            member(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                None => return Err(self.err("unexpected end of input")),
                Some(_) => return Err(self.err("expected ',' or '}'")),
            }
        }
        self.leave();
        Ok(())
    }

    fn string(&mut self) -> Result<String, JsonError> {
        self.pos += 1; // opening quote
        let start = self.pos;
        // Fast path: no escapes, one scan to the closing quote.
        self.pos = scan_string(self.bytes, self.pos);
        match self.peek() {
            None => return Err(self.err("unterminated string")),
            Some(b'"') => {
                let s = self.src[start..self.pos].to_owned();
                self.pos += 1;
                return Ok(s);
            }
            Some(b'\\') => {}
            Some(_) => return Err(self.err("unescaped control character in string")),
        }
        let mut out = String::with_capacity(self.pos - start + 16);
        out.push_str(&self.src[start..self.pos]);
        loop {
            let run = self.pos;
            self.pos = scan_string(self.bytes, self.pos);
            match self.peek() {
                None => return Err(self.err("unterminated string")),
                Some(b'"' | b'\\') => {}
                Some(_) => return Err(self.err("unescaped control character in string")),
            }
            out.push_str(&self.src[run..self.pos]);
            if self.bytes[self.pos] == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            // Escape sequence.
            self.pos += 1;
            let Some(esc) = self.peek() else {
                return Err(self.err("unterminated string"));
            };
            self.pos += 1;
            match esc {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'/' => out.push('/'),
                b'b' => out.push('\u{8}'),
                b'f' => out.push('\u{c}'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => out.push(self.unicode_escape()?),
                _ => {
                    self.pos -= 1;
                    return Err(self.err("invalid escape sequence"));
                }
            }
        }
    }

    /// [`Parser::string`], borrowed from the input when there are no
    /// escapes.
    #[inline]
    fn string_cow(&mut self) -> Result<Cow<'a, str>, JsonError> {
        let open = self.pos;
        let start = open + 1;
        let end = scan_string(self.bytes, start);
        if self.bytes.get(end) == Some(&b'"') {
            self.pos = end + 1;
            return Ok(Cow::Borrowed(&self.src[start..end]));
        }
        // Escapes (or an error): decode it the usual way.
        self.string().map(Cow::Owned)
    }

    fn hex4(&mut self) -> Result<u32, JsonError> {
        let Some(digits) = self.bytes.get(self.pos..self.pos + 4) else {
            return Err(self.err("truncated \\u escape"));
        };
        let mut code = 0u32;
        for &d in digits {
            let v = match d {
                b'0'..=b'9' => d - b'0',
                b'a'..=b'f' => d - b'a' + 10,
                b'A'..=b'F' => d - b'A' + 10,
                _ => return Err(self.err("invalid hex digit in \\u escape")),
            };
            code = code * 16 + u32::from(v);
        }
        self.pos += 4;
        Ok(code)
    }

    /// Decode the escape after `\u` (including a surrogate pair).
    fn unicode_escape(&mut self) -> Result<char, JsonError> {
        let start = self.pos - 2;
        let first = self.hex4()?;
        let code = match first {
            0xD800..=0xDBFF => {
                if !self.bytes[self.pos..].starts_with(b"\\u") {
                    return Err(JsonError::new("unpaired surrogate in \\u escape", start));
                }
                self.pos += 2;
                let second = self.hex4()?;
                if !(0xDC00..=0xDFFF).contains(&second) {
                    return Err(JsonError::new("unpaired surrogate in \\u escape", start));
                }
                0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00)
            }
            0xDC00..=0xDFFF => {
                return Err(JsonError::new("unpaired surrogate in \\u escape", start));
            }
            c => c,
        };
        char::from_u32(code).ok_or_else(|| JsonError::new("invalid \\u escape", start))
    }

    /// Skip ASCII digits, accumulating them into `acc` (wrapping: callers
    /// only use it when few enough digits were read). Returns how many.
    #[inline]
    fn digits(&mut self, acc: &mut u64) -> usize {
        let start = self.pos;
        while let Some(d @ b'0'..=b'9') = self.peek() {
            *acc = acc.wrapping_mul(10).wrapping_add(u64::from(d - b'0'));
            self.pos += 1;
        }
        self.pos - start
    }

    fn number(&mut self) -> Result<Value, JsonError> {
        let start = self.pos;
        let negative = self.peek() == Some(b'-');
        if negative {
            self.pos += 1;
        }
        // The significant digits as an integer (exact while there are at
        // most 19 of them) and the decimal exponent applied to it.
        let mut mantissa = 0u64;
        let mut digit_count = match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if let Some(b'0'..=b'9') = self.peek() {
                    return Err(self.err("leading zeros are not allowed"));
                }
                1
            }
            Some(b'1'..=b'9') => self.digits(&mut mantissa),
            _ => return Err(self.err("expected a digit")),
        };
        let mut integral = true;
        let mut exponent = 0i64;
        if self.peek() == Some(b'.') {
            integral = false;
            self.pos += 1;
            let fraction = self.digits(&mut mantissa);
            if fraction == 0 {
                return Err(self.err("expected a digit after '.'"));
            }
            digit_count += fraction;
            exponent -= i64::try_from(fraction).unwrap_or(i64::MAX);
        }
        if let Some(b'e' | b'E') = self.peek() {
            integral = false;
            self.pos += 1;
            let negative_exp = match self.peek() {
                Some(b'-') => {
                    self.pos += 1;
                    true
                }
                Some(b'+') => {
                    self.pos += 1;
                    false
                }
                _ => false,
            };
            let mut exp = 0u64;
            let exp_digits = self.digits(&mut exp);
            if exp_digits == 0 {
                return Err(self.err("expected a digit in exponent"));
            }
            // Only small exponents take the fast path below; anything with
            // more digits is out of its range either way.
            let exp = if exp_digits > 6 {
                1_000_000
            } else {
                i64::try_from(exp).unwrap_or(1_000_000)
            };
            exponent += if negative_exp { -exp } else { exp };
        }
        if integral && digit_count <= 18 {
            // Below 10^18: no wrapping happened and it fits an i64.
            let magnitude = i64::try_from(mantissa).unwrap_or(i64::MAX);
            return Ok(Value::Int(if negative { -magnitude } else { magnitude }));
        }
        if !integral
            && digit_count <= 19
            && mantissa <= MAX_EXACT_INT
            && (-22..=22).contains(&exponent)
        {
            // Clinger's fast path: the mantissa and the power of ten are
            // both exact doubles, so one correctly rounded operation gives
            // the correctly rounded result.
            #[allow(clippy::cast_precision_loss)] // at most 2^53: exact
            let m = mantissa as f64;
            let power = POWERS_OF_TEN[usize::try_from(exponent.unsigned_abs()).unwrap_or(0)];
            let magnitude = if exponent < 0 { m / power } else { m * power };
            return Ok(Value::Float(if negative { -magnitude } else { magnitude }));
        }
        let text = &self.src[start..self.pos];
        if integral && let Ok(i) = text.parse::<i64>() {
            return Ok(Value::Int(i));
        }
        match text.parse::<f64>() {
            Ok(f) if f.is_finite() => Ok(Value::Float(f)),
            _ => Err(JsonError::new("number out of range", start)),
        }
    }
}

/// 2^53: the integers up to here are exact doubles.
const MAX_EXACT_INT: u64 = 1 << 53;

/// 10^0 ..= 10^22, the powers of ten that are exact doubles.
const POWERS_OF_TEN: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

/// The bytes a string scan stops at: `"`, `\\` and the control
/// characters (which must be escaped).
const fn stops_string(b: u8) -> bool {
    b == b'"' || b == b'\\' || b < 0x20
}

/// One high bit per byte of the little-endian word `w` that is `"`, `\\`
/// or below `0x20`. Above the lowest set bit there can be false positives
/// (borrows propagate upwards), so only the lowest one is meaningful.
#[inline]
const fn string_stops(w: u64) -> u64 {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let ctrl = w.wrapping_sub(LO * 0x20) & !w;
    let q = w ^ (LO * b'"' as u64);
    let quote = q.wrapping_sub(LO) & !q;
    let bs = w ^ (LO * b'\\' as u64);
    let backslash = bs.wrapping_sub(LO) & !bs;
    (ctrl | quote | backslash) & HI
}

/// The index of the first byte at or after `i` that ends a run of plain
/// string content ([`stops_string`]), or `bytes.len()`.
#[inline]
fn scan_string(bytes: &[u8], i: usize) -> usize {
    /// How much is scanned inline before calling the AVX2 kernel. `bytes`
    /// is the rest of the document, not of the string, so its length says
    /// nothing about the run's: most keys and values end within this probe
    /// and never pay for the call, which cannot be inlined.
    #[cfg(target_arch = "x86_64")]
    const PROBE: usize = 16;

    #[cfg(target_arch = "x86_64")]
    if bytes.len().saturating_sub(i) >= PROBE + avx2::WIDTH {
        let probed = i + PROBE;
        let end = scan_string_swar(&bytes[..probed], i);
        if end < probed {
            return end;
        }
        return avx2::scan_string(bytes, probed);
    }
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    if bytes.len().saturating_sub(i) >= neon::WIDTH {
        return neon::scan_string(bytes, i);
    }
    scan_string_swar(bytes, i)
}

/// The index of the first byte at or after `i` that ends a run of plain
/// string content ([`stops_string`]), or `bytes.len()`. Scans eight bytes
/// at a time.
#[inline]
fn scan_string_swar(bytes: &[u8], mut i: usize) -> usize {
    while let Some(chunk) = bytes.get(i..i + 8) {
        let mut word = [0u8; 8];
        word.copy_from_slice(chunk);
        let stops = string_stops(u64::from_le_bytes(word));
        if stops != 0 {
            return i + (stops.trailing_zeros() / 8) as usize;
        }
        i += 8;
    }
    while i < bytes.len() && !stops_string(bytes[i]) {
        i += 1;
    }
    i
}

#[cfg(target_arch = "x86_64")]
#[allow(unsafe_code)]
mod avx2 {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_min_epu8, _mm256_movemask_epi8,
        _mm256_or_si256, _mm256_set1_epi8,
    };

    use super::scan_string_swar;

    /// Bytes per vector.
    pub(super) const WIDTH: usize = size_of::<__m256i>();

    /// [`scan_string_avx2`] where the CPU has AVX2, else
    /// [`scan_string_swar`]. The check is a constant when AVX2 is enabled at
    /// compile time, and a cached load otherwise.
    #[inline]
    pub(super) fn scan_string(bytes: &[u8], i: usize) -> usize {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: the CPU supports AVX2, as just checked.
            unsafe { scan_string_avx2(bytes, i) }
        } else {
            scan_string_swar(bytes, i)
        }
    }

    /// [`scan_string_swar`], 32 bytes at a time. Safe but for needing AVX2:
    /// any `bytes` and `i` will do.
    #[target_feature(enable = "avx2")]
    pub(super) fn scan_string_avx2(bytes: &[u8], mut i: usize) -> usize {
        let Some(tail) = bytes.get(i..) else {
            return i;
        };
        let (chunks, _) = tail.as_chunks::<WIDTH>();
        let ctrl_max = _mm256_set1_epi8(0x1F);
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());

        for chunk in chunks {
            // SAFETY: `chunk` is `&[u8; WIDTH]`, so 32 bytes are valid for an
            // unaligned 256-bit load (`_mm256_loadu_si256` has no alignment
            // requirement).
            #[allow(clippy::cast_ptr_alignment)]
            let v = unsafe { _mm256_loadu_si256(chunk.as_ptr().cast::<__m256i>()) };
            let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, ctrl_max), v);
            let is_quote = _mm256_cmpeq_epi8(v, quote);
            let is_bs = _mm256_cmpeq_epi8(v, backslash);
            let stops = _mm256_or_si256(_mm256_or_si256(is_ctrl, is_quote), is_bs);
            let mask = _mm256_movemask_epi8(stops);
            if mask != 0 {
                return i + mask.trailing_zeros() as usize;
            }
            i += WIDTH;
        }

        scan_string_swar(bytes, i)
    }
}

#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
#[allow(unsafe_code)]
mod neon {
    use std::arch::aarch64::{
        vceqq_u8, vcleq_u8, vdupq_n_u8, vget_lane_u64, vld1q_u8, vmaxvq_u8, vorrq_u8,
        vreinterpret_u64_u8, vreinterpretq_u16_u8, vshrn_n_u16,
    };

    use super::scan_string_swar;

    /// Bytes per NEON vector.
    pub(super) const WIDTH: usize = 16;

    /// [`scan_string_swar`], 16 bytes at a time using baseline `aarch64` NEON.
    #[inline]
    pub(super) fn scan_string(bytes: &[u8], mut i: usize) -> usize {
        let Some(tail) = bytes.get(i..) else {
            return i;
        };
        let (chunks, _) = tail.as_chunks::<WIDTH>();
        // SAFETY: NEON is mandatory on `aarch64` and every `chunk` has 16 readable bytes.
        unsafe {
            let ctrl_max = vdupq_n_u8(0x1F);
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');

            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let is_ctrl = vcleq_u8(v, ctrl_max);
                let is_quote = vceqq_u8(v, quote);
                let is_bs = vceqq_u8(v, backslash);
                let stops = vorrq_u8(vorrq_u8(is_ctrl, is_quote), is_bs);
                if vmaxvq_u8(stops) != 0 {
                    let narrow = vshrn_n_u16(vreinterpretq_u16_u8(stops), 4);
                    let mask = vget_lane_u64(vreinterpret_u64_u8(narrow), 0);
                    return i + (mask.trailing_zeros() as usize >> 2);
                }
                i += WIDTH;
            }
        }

        scan_string_swar(bytes, i)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(s: &str) -> Value {
        parse(s).unwrap_or_else(|e| panic!("{s:?}: {e}"))
    }

    fn err(s: &str) -> JsonError {
        parse(s).expect_err(s)
    }

    #[test]
    fn scalars() {
        assert_eq!(ok("null"), Value::Null);
        assert_eq!(ok(" true "), Value::Boolean(true));
        assert_eq!(ok("false"), Value::Boolean(false));
        assert_eq!(ok("0"), Value::Int(0));
        assert_eq!(ok("-0"), Value::Int(0));
        assert_eq!(ok("-12"), Value::Int(-12));
        assert_eq!(ok("1.5"), Value::Float(1.5));
        assert_eq!(ok("1e2"), Value::Float(100.0));
        assert_eq!(ok("-2.5E-1"), Value::Float(-0.25));
        assert_eq!(ok("9223372036854775807"), Value::Int(i64::MAX));
        assert_eq!(ok("-9223372036854775808"), Value::Int(i64::MIN));
        assert_eq!(
            ok("9223372036854775808"),
            Value::Float(9_223_372_036_854_775_808.0)
        );
        assert_eq!(ok(r#""""#), Value::String(String::new()));
    }

    #[test]
    fn strings_and_escapes() {
        assert_eq!(
            ok(r#""a\"b\\c\/d\b\f\n\r\t""#),
            Value::from("a\"b\\c/d\u{8}\u{c}\n\r\t")
        );
        assert_eq!(ok(r#""é中""#), Value::from("é中"));
        assert_eq!(ok(r#""😀""#), Value::from("😀"));
        assert_eq!(ok("\"héllo 😀\""), Value::from("héllo 😀"));
        assert_eq!(ok(r#""x\u0000y""#), Value::from("x\0y"));
    }

    #[test]
    fn containers_keep_order() {
        let v = ok(r#" { "b" : [1, {"c": null}, []], "a": {} } "#);
        assert_eq!(v.to_json_string(), r#"{"b":[1,{"c":null},[]],"a":{}}"#);
        let dup = ok(r#"{"a":1,"b":2,"a":3}"#);
        assert_eq!(dup.to_json_string(), r#"{"a":3,"b":2}"#);
    }

    #[test]
    fn round_trips_through_the_encoder() {
        let text =
            r#"{"s":"q\"\\\n\u0001é","n":[-1,2.25,1e+300],"o":{"t":true,"f":false,"z":null}}"#;
        let value = ok(text);
        assert_eq!(ok(&value.to_json_string()), value);
    }

    #[test]
    fn rejects_invalid_json() {
        for (input, message) in [
            ("", "unexpected end of input"),
            ("   ", "unexpected end of input"),
            ("nul", "invalid literal"),
            ("True", "expected a JSON value"),
            ("[1,]", "expected a JSON value"),
            ("[1 2]", "expected ',' or ']'"),
            ("{\"a\":1,}", "expected a string key"),
            ("{a:1}", "expected a string key"),
            ("{\"a\" 1}", "expected ':'"),
            ("{\"a\":1", "unexpected end of input"),
            ("[", "unexpected end of input"),
            ("01", "leading zeros are not allowed"),
            ("-", "expected a digit"),
            ("1.", "expected a digit after '.'"),
            (".5", "expected a JSON value"),
            ("1e", "expected a digit in exponent"),
            ("+1", "expected a JSON value"),
            ("1e999", "number out of range"),
            ("\"abc", "unterminated string"),
            ("\"a\nb\"", "unescaped control character in string"),
            (r#""\x""#, "invalid escape sequence"),
            (r#""\u12""#, "truncated \\u escape"),
            (r#""\u12G4""#, "invalid hex digit in \\u escape"),
            (r#""\ud800""#, "unpaired surrogate in \\u escape"),
            (r#""\ud800A""#, "unpaired surrogate in \\u escape"),
            (r#""\udc00""#, "unpaired surrogate in \\u escape"),
            ("1 2", "unexpected trailing characters"),
            ("{} x", "unexpected trailing characters"),
            ("// c\n1", "expected a JSON value"),
            ("NaN", "expected a JSON value"),
        ] {
            assert_eq!(err(input).message(), message, "{input:?}");
        }
    }

    #[test]
    fn reports_offsets() {
        assert_eq!(err("[1, 2,]").offset(), 6);
        assert_eq!(err("{\"a\": tru}").offset(), 6);
        assert_eq!(err(r#""ab\ud800""#).offset(), 3);
        assert_eq!(
            err("[1] ]").to_string(),
            "unexpected trailing characters at byte 4"
        );
    }

    #[test]
    fn limits_depth() {
        let deep = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
        assert!(parse(&deep(DEFAULT_MAX_NESTING)).is_ok());
        assert_eq!(
            err(&deep(DEFAULT_MAX_NESTING + 1)).message(),
            "nesting too deep"
        );
        // Depth is released when containers close, so siblings do not add up.
        let siblings = format!("[{}]", vec![deep(DEFAULT_MAX_NESTING - 1); 3].join(","));
        assert!(parse(&siblings).is_ok());
        assert!(parse_with_max_depth("1", 0).is_ok());
        assert!(parse_with_max_depth("{}", 0).is_err());
        // Hostile input fails cleanly instead of overflowing the stack.
        assert!(parse(&"[".repeat(1_000_000)).is_err());
    }

    /// The value `std` gives `text` (the decoder's reference behaviour).
    fn reference_number(text: &str) -> Value {
        let integral = !text.contains(['.', 'e', 'E']);
        if integral && let Ok(i) = text.parse::<i64>() {
            return Value::Int(i);
        }
        Value::Float(text.parse::<f64>().unwrap())
    }

    fn same_number(text: &str) {
        let decoded = ok(text);
        let expected = reference_number(text);
        match (&decoded, &expected) {
            (Value::Float(a), Value::Float(b)) => {
                assert_eq!(a.to_bits(), b.to_bits(), "{text}: {a} vs {b}");
            }
            _ => assert_eq!(decoded, expected, "{text}"),
        }
    }

    #[test]
    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    fn numbers_match_std_parsing() {
        for text in [
            "0",
            "-0",
            "7",
            "-7",
            "999999999999999999",
            "-999999999999999999",
            "1000000000000000000",
            "9223372036854775807",
            "-9223372036854775808",
            "9223372036854775808",
            "18446744073709551616",
            "0.0",
            "-0.0",
            "0e0",
            "-0E-0",
            "0.1",
            "0.2",
            "0.3",
            "1.5",
            "-2.5E-1",
            "1e22",
            "1e23",
            "1e-22",
            "1e-23",
            "9007199254740992.0",
            "9007199254740993.0",
            "9007199254740993",
            "123456789012345678e-5",
            "1234567890123456789e-3",
            "4.9e-324",
            "2.2250738585072014e-308",
            "1.7976931348623157e308",
            "0.000000000000000000000000001",
            "1e0000001",
            "3.141592653589793",
            "2.718281828459045e+0",
            "100e-2",
            "12345.6789e3",
        ] {
            same_number(text);
        }
        // Pseudo-random mantissas and exponents around the fast path's
        // limits (2^53, 19 digits, |e| <= 22).
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..20_000 {
            let r = next();
            let digits = 1 + (r % 20) as usize;
            let mut mantissa = (next() % 9 + 1).to_string();
            while mantissa.len() < digits {
                mantissa.push(char::from(b'0' + (next() % 10) as u8));
            }
            let point = (next() % (digits as u64 + 1)) as usize;
            let exp = (next() % 61) as i64 - 30;
            let sign = if r & 1 == 0 { "" } else { "-" };
            let text = match r % 4 {
                0 => format!("{sign}{mantissa}"),
                1 if point > 0 && point < digits => {
                    format!("{sign}{}.{}", &mantissa[..point], &mantissa[point..])
                }
                2 => format!("{sign}{mantissa}e{exp}"),
                _ => format!("{sign}0.{mantissa}E{exp:+}"),
            };
            same_number(&text);
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[allow(unsafe_code)]
    fn assert_avx2_matches_swar(bytes: &[u8], from: usize, swar: usize) {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support was verified by the runtime check above.
            let simd = unsafe { avx2::scan_string_avx2(bytes, from) };
            assert_eq!(
                simd,
                swar,
                "scan_string_avx2 mismatch for len={} from={from}",
                bytes.len()
            );
        }
    }

    fn assert_scan_eq(bytes: &[u8], from: usize, expected: usize) {
        let swar = scan_string_swar(bytes, from);
        assert_eq!(
            swar,
            expected,
            "scan_string_swar mismatch for len={} from={from}",
            bytes.len()
        );
        let dispatched = scan_string(bytes, from);
        assert_eq!(
            dispatched,
            expected,
            "scan_string mismatch for len={} from={from}",
            bytes.len()
        );
        #[cfg(target_arch = "x86_64")]
        assert_avx2_matches_swar(bytes, from, swar);
    }

    #[test]
    fn string_scan_finds_the_first_stop() {
        // Every stop byte at every offset of buffers spanning several words,
        // after plain ASCII and after bytes >= 0x80 (which never stop).
        let fillers = [b'a', 0x7F, 0x80, 0xC3, 0xFF, b' ', b'!', b'#', b'[', b']'];
        let stops = [b'"', b'\\', 0x00, 0x01, 0x1F];
        for len in 0..24 {
            for &fill in &fillers {
                let plain = vec![fill; len];
                assert_scan_eq(&plain, 0, len);
                for at in 0..len {
                    for &stop in &stops {
                        let mut bytes = plain.clone();
                        bytes[at] = stop;
                        // A later stop must not be reported first.
                        if at + 1 < len {
                            bytes[len - 1] = b'"';
                        }
                        for from in 0..=at {
                            assert_scan_eq(&bytes, from, at);
                        }
                    }
                }
            }
        }
        // Bytes just outside the stop set.
        for b in 0x20..=0xFF_u8 {
            let stop = b == b'"' || b == b'\\';
            assert_eq!(scan_string(&[b; 9], 0) == 0, stop, "{b:#x}");
        }
    }

    #[test]
    fn string_scan_exhaustive_lengths_offsets_and_bytes() {
        const OFFSETS: [usize; 6] = [0, 1, 7, 15, 31, 32];

        // Every non-stop byte across lengths 0..=128 and starting offsets.
        for b in 0x00..=0xFF_u8 {
            if stops_string(b) {
                continue;
            }
            let buf = [b; 128];
            for len in 0..=128 {
                let slice = &buf[..len];
                for from in OFFSETS {
                    if from <= len {
                        assert_scan_eq(slice, from, len);
                    }
                }
            }
        }

        // Every stop byte (0x00..=0x1F, '"', '\\') at every stop position
        // 0..len across lengths 0..=128 and starting offsets, using a mixed
        // filler containing ASCII, 0x7F, 0x80, and 0xFF alongside a trailing
        // stop so the earliest stop must win across chunk boundaries.
        let all_stops: Vec<u8> = (0x00..=0x1F).chain(*b"\"\\").collect();
        let pattern = [b'a', 0x7F, 0x80, 0xFF];
        let mut mixed = [0u8; 128];
        for (idx, slot) in mixed.iter_mut().enumerate() {
            *slot = pattern[idx % pattern.len()];
        }
        for len in 0..=128 {
            for from in OFFSETS {
                if from <= len {
                    assert_scan_eq(&mixed[..len], from, len);
                }
            }
            for at in 0..len {
                let saved_at = mixed[at];
                let has_later = at + 1 < len;
                let saved_last = mixed[len - 1];
                if has_later {
                    mixed[len - 1] = b'"';
                }
                for &stop in &all_stops {
                    mixed[at] = stop;
                    for from in OFFSETS {
                        if from <= at {
                            assert_scan_eq(&mixed[..len], from, at);
                        }
                    }
                }
                mixed[at] = saved_at;
                if has_later {
                    mixed[len - 1] = saved_last;
                }
            }
        }

        // Homogeneous fillers (ASCII and high-bit boundaries) across all
        // lengths 0..=128, every position 0..len, and representative stops.
        for fill in pattern {
            let mut buf = [fill; 128];
            for len in 0..=128 {
                for at in 0..len {
                    for stop in [0x00, 0x1F, b'"', b'\\'] {
                        buf[at] = stop;
                        for from in OFFSETS {
                            if from <= at {
                                assert_scan_eq(&buf[..len], from, at);
                            }
                        }
                    }
                    buf[at] = fill;
                }
            }
        }
    }

    #[test]
    fn string_scan_past_the_end_stays_put() {
        for len in [0, 1, 31, 32, 64] {
            for past in [1, 8, 32, 100] {
                assert_scan_eq(&vec![b'"'; len], len + past, len + past);
            }
        }
    }

    #[test]
    fn long_strings_parse_and_object_members_at_chunk_boundaries() {
        // Plain long strings (ASCII and multibyte UTF-8) across 64..=512 bytes.
        for len in [64, 96, 128, 255, 256, 512] {
            let plain = "x".repeat(len);
            let json_str = format!("\"{plain}\"");
            assert_eq!(ok(&json_str), Value::String(plain.clone()));

            let obj = format!("{{\"{plain}\":\"{plain}\"}}");
            let (seen, top) = members(&obj).unwrap();
            assert_eq!(top, TopLevel::Object);
            assert_eq!(seen, vec![(plain.clone(), Value::String(plain))]);
        }

        // Long UTF-8 string with multibyte bytes (>= 0x80) spanning many 32-byte chunks.
        let utf8 = "héllo_世界_😀_".repeat(32);
        assert!(utf8.len() > 400);
        assert_eq!(ok(&format!("\"{utf8}\"")), Value::String(utf8.clone()));

        // Escapes placed at AVX2 chunk boundaries (31, 32, 33, 63, 64) in
        // both values and object keys of long strings (64..=512 bytes).
        let boundary_offsets = [31, 32, 33, 63, 64];
        for total_len in [64, 128, 256, 512] {
            for &pos in &boundary_offsets {
                for (esc, decoded_ch) in [
                    (r#"\""#, "\""),
                    (r"\\", "\\"),
                    (r"\n", "\n"),
                    (r"\u00e9", "é"),
                ] {
                    let prefix = "a".repeat(pos);
                    let suffix = "b".repeat(total_len - pos);
                    let raw = format!("\"{prefix}{esc}{suffix}\"");
                    let expected = format!("{prefix}{decoded_ch}{suffix}");
                    assert_eq!(ok(&raw), Value::String(expected.clone()));

                    let obj = format!("{{{raw}:{raw}}}");
                    let (seen, top) = members(&obj).unwrap();
                    assert_eq!(top, TopLevel::Object);
                    assert_eq!(seen, vec![(expected.clone(), Value::String(expected))]);
                }
            }
        }

        // Multiple escapes spaced across several 32-byte chunks.
        let multi_raw = format!(
            "\"{}\\\"{}\\\\{}\\n{}\"",
            "a".repeat(33),
            "b".repeat(64),
            "c".repeat(31),
            "d".repeat(65),
        );
        let multi_expected = format!(
            "{}\"{}\\{}\n{}",
            "a".repeat(33),
            "b".repeat(64),
            "c".repeat(31),
            "d".repeat(65),
        );
        assert_eq!(ok(&multi_raw), Value::String(multi_expected));

        // Unescaped control characters at boundary offsets 31, 32, 33, 63, 64.
        for &pos in &boundary_offsets {
            for ctrl in ['\x00', '\x01', '\n', '\x1f'] {
                let mut raw = String::with_capacity(130);
                raw.push('"');
                raw.push_str(&"a".repeat(pos));
                raw.push(ctrl);
                raw.push_str(&"b".repeat(128 - pos));
                raw.push('"');

                let e = err(&raw);
                assert_eq!(e.message(), "unescaped control character in string");
                assert_eq!(e.offset(), 1 + pos);

                let obj = format!("{{\"k\":{raw}}}");
                let obj_err = members(&obj).unwrap_err();
                assert_eq!(obj_err, parse_slice(obj.as_bytes()).unwrap_err());
                assert_eq!(obj_err.message(), "unescaped control character in string");
                assert_eq!(obj_err.offset(), 6 + pos);
            }
        }

        // Unterminated long string reports exact EOF offset.
        let unterminated = format!("\"{}", "z".repeat(256));
        let e = err(&unterminated);
        assert_eq!(e.message(), "unterminated string");
        assert_eq!(e.offset(), 257);
    }

    /// `parse_object_members`, as `(members, top level)`.
    fn members(input: &str) -> Result<(Vec<(String, Value)>, TopLevel), JsonError> {
        let mut seen = Vec::new();
        let top = parse_object_members(input.as_bytes(), |k, v| seen.push((k.to_owned(), v)))?;
        Ok((seen, top))
    }

    #[test]
    fn object_members_in_document_order() {
        let (seen, top) =
            members(r#" {"b": [1, {"c": null}], "a\u00e9": {}, "b": "again", "": 1.5} "#).unwrap();
        assert_eq!(top, TopLevel::Object);
        assert_eq!(
            seen,
            vec![
                ("b".to_owned(), ok(r#"[1, {"c": null}]"#)),
                ("aé".to_owned(), ok("{}")),
                ("b".to_owned(), Value::from("again")),
                (String::new(), Value::Float(1.5)),
            ]
        );
        assert_eq!(members("{}").unwrap(), (vec![], TopLevel::Object));
        for other in ["[1, 2]", "\"s\"", "null", "-3"] {
            assert_eq!(
                members(other).unwrap(),
                (vec![], TopLevel::Other(ok(other)))
            );
        }
    }

    #[test]
    fn object_members_report_what_parse_reports() {
        // Every rejected input gives the same error as `parse_slice`.
        for input in [
            "",
            "{",
            "{\"a\":1,}",
            "{\"a\" 1}",
            "{\"a\":1",
            "{a:1}",
            "{} x",
            "{\"a\":[1,]}",
            "[1 2]",
            "\"\\x\"",
            "{\"a\":\"\\ud800\"}",
            "{\"a\":01}",
            "{\"\u{1}\":1}",
        ] {
            let expected = parse_slice(input.as_bytes()).expect_err(input);
            assert_eq!(members(input).expect_err(input), expected, "{input:?}");
        }
        let e = parse_object_members(b"{\"\xff\":1}", |_, _| {}).unwrap_err();
        assert_eq!((e.message(), e.offset()), ("invalid UTF-8", 2));
        // The top-level object counts towards the depth limit.
        let deep = |n: usize| format!("{{\"a\":{}{}}}", "[".repeat(n), "]".repeat(n));
        assert!(members(&deep(DEFAULT_MAX_NESTING - 1)).is_ok());
        assert_eq!(
            members(&deep(DEFAULT_MAX_NESTING)).unwrap_err(),
            parse(&deep(DEFAULT_MAX_NESTING)).unwrap_err()
        );
    }

    #[test]
    fn slices_must_be_utf8() {
        assert_eq!(
            parse_slice(b"[\"ok\"]").unwrap(),
            Value::List(vec![Value::from("ok")])
        );
        let e = parse_slice(b"\"\xff\"").unwrap_err();
        assert_eq!((e.message(), e.offset()), ("invalid UTF-8", 1));
    }
}
