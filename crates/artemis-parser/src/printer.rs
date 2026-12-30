//! GraphQL AST printer supporting pretty and compact round-trip formatting.

use std::cell::RefCell;
use std::fmt;

use crate::ast::{
    Argument, Definition, Directive, DirectiveDefinition, DirectiveExtension, Document,
    EnumTypeDefinition, EnumTypeExtension, EnumValueDefinition, Field, FieldDefinition,
    FragmentDefinition, FragmentSpread, InlineFragment, InputObjectTypeDefinition,
    InputObjectTypeExtension, InputValueDefinition, InterfaceTypeDefinition,
    InterfaceTypeExtension, Name, ObjectTypeDefinition, ObjectTypeExtension, OperationDefinition,
    OperationType, RootOperationTypeDefinition, ScalarTypeDefinition, ScalarTypeExtension,
    SchemaCoordinate, SchemaDefinition, SchemaExtension, Selection, SelectionSet, StringValue,
    Type, TypeDefinition, TypeExtension, UnionTypeDefinition, UnionTypeExtension, Value, ValueKind,
    VariableDefinition,
};
use crate::compact_str::{CompactStr, INLINE_CAP};
use crate::simd::{
    scan_block_print_special, scan_quoted_ascii_safe, scan_until_lf, scan_until_quote,
};

const NEWLINE_SPACES: &str = "\n                                                                ";
const MAX_FAST_INDENT: usize = (NEWLINE_SPACES.len() - 1) / 2;
const STAGE_CAP: usize = 4096;

thread_local! {
    static PRINT_STAGE: RefCell<[u8; STAGE_CAP]> = const { RefCell::new([0u8; STAGE_CAP]) };
}

#[inline]
fn scan_quoted_safe(bytes: &[u8]) -> usize {
    let len = bytes.len();
    let mut i = scan_quoted_ascii_safe(bytes, 0);
    while i < len && QUOTED_SAFE[bytes[i] as usize] {
        i += 1;
    }
    i
}

/// Bytes that can be emitted verbatim inside a quoted GraphQL string literal
/// (printable ASCII other than `"` and `\`, plus non-`0xC2` UTF-8 bytes).
const QUOTED_SAFE: [bool; 256] = {
    let mut table = [false; 256];
    let mut b = 0x20usize;
    while b < 0x7F {
        table[b] = true;
        b += 1;
    }
    table[b'"' as usize] = false;
    table[b'\\' as usize] = false;
    let mut b = 0x80usize;
    while b < 256 {
        table[b] = b != 0xC2;
        b += 1;
    }
    table
};

/// Options controlling how GraphQL AST nodes are formatted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrintOptions {
    /// Indentation unit per nesting level in pretty mode (default `"  "`).
    pub indent: &'static str,
    /// If `true`, omit unnecessary whitespace and newlines (single-line output).
    pub compact: bool,
}

impl Default for PrintOptions {
    fn default() -> Self {
        Self {
            indent: "  ",
            compact: false,
        }
    }
}

/// Format a [`Document`] into canonical pretty-printed GraphQL source text.
pub fn print_document(doc: &Document) -> String {
    print_document_with_options(doc, PrintOptions::default())
}

/// Format a [`Document`] into compact GraphQL source text with minimal whitespace.
pub fn print_document_compact(doc: &Document) -> String {
    print_document_with_options(
        doc,
        PrintOptions {
            indent: "",
            compact: true,
        },
    )
}

/// Format a [`Document`] using explicit [`PrintOptions`].
pub fn print_document_with_options(doc: &Document, options: PrintOptions) -> String {
    let estimated_cap = if doc.span.is_empty() {
        doc.definitions.len().saturating_mul(128).max(256)
    } else {
        let base = doc.span.len();
        if options.compact {
            base.max(64)
        } else {
            base.saturating_add(base / 8).max(64)
        }
    };

    with_stage(|stage| {
        let sink = BufferedSink::new(stage, estimated_cap);
        if options.compact {
            let mut printer = Printer::<_, true, false>::new(sink, options.indent);
            printer.print_document(doc);
            printer.into_sink().into_string()
        } else if options.indent == "  " {
            let mut printer = Printer::<_, false, true>::new(sink, "  ");
            printer.print_document(doc);
            printer.into_sink().into_string()
        } else {
            let mut printer = Printer::<_, false, false>::new(sink, options.indent);
            printer.print_document(doc);
            printer.into_sink().into_string()
        }
    })
}

#[inline]
fn with_stage<R>(f: impl FnOnce(&mut [u8; STAGE_CAP]) -> R) -> R {
    PRINT_STAGE.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            f(&mut guard)
        } else {
            let mut fallback = [0u8; STAGE_CAP];
            f(&mut fallback)
        }
    })
}

/// Format a single [`Value`] into GraphQL syntax.
pub fn print_value(value: &Value) -> String {
    let buf = Vec::with_capacity(32);
    let mut printer = Printer::<_, false, true>::new(buf, "  ");
    printer.print_value(value);
    String::from_utf8(printer.into_sink()).unwrap_or_default()
}

/// Format a single [`Type`] into GraphQL syntax.
pub fn print_type(ty: &Type) -> String {
    let buf = Vec::with_capacity(32);
    let mut printer = Printer::<_, false, true>::new(buf, "  ");
    printer.print_type(ty);
    String::from_utf8(printer.into_sink()).unwrap_or_default()
}

/// Format a [`SchemaCoordinate`] into GraphQL syntax.
pub fn print_schema_coordinate(coord: &SchemaCoordinate) -> String {
    coord.to_string()
}

/// Format a Rust string slice as a single-line GraphQL string literal (`"..."`),
/// escaping quotes, backslashes, and ASCII/C1 control characters (`U+0000..=U+001F`,
/// `U+007F..=U+009F`).
pub fn print_string(s: &str) -> String {
    let buf = Vec::with_capacity(s.len() + 2);
    let mut printer = Printer::<_, false, true>::new(buf, "  ");
    printer.write_quoted_str(s);
    String::from_utf8(printer.into_sink()).unwrap_or_default()
}

/// Return `true` if `s` can be faithfully printed as a GraphQL block string
/// (`"""..."""`) and decoded back identically by `BlockStringValue`.
pub fn is_printable_as_block_string(s: &str) -> bool {
    !matches!(analyze_block_bytes(s.as_bytes()), BlockKind::NotPrintable)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockKind {
    NotPrintable,
    PlainSingleLine,
    SingleLine { has_triple_quote: bool },
    MultiLine { has_triple_quote: bool },
}

#[inline]
fn analyze_block_bytes(bytes: &[u8]) -> BlockKind {
    let len = bytes.len();
    if len == 0 {
        return BlockKind::PlainSingleLine;
    }

    let i = scan_block_print_special(bytes, 0);
    if i >= len {
        return if bytes[0] != b' ' && bytes[0] != b'\t' {
            BlockKind::PlainSingleLine
        } else if is_all_ws(bytes) {
            BlockKind::NotPrintable
        } else {
            BlockKind::SingleLine {
                has_triple_quote: false,
            }
        };
    }

    analyze_block_bytes_slow(bytes, i)
}

#[inline(never)]
fn analyze_block_bytes_slow(bytes: &[u8], mut i: usize) -> BlockKind {
    let len = bytes.len();
    let mut has_triple_quote = false;
    let mut has_newline = false;
    let mut last_nl = 0usize;
    let mut has_zero_indent_after_first = false;

    loop {
        match bytes[i] {
            b'"' => {
                if i + 2 < len && bytes[i + 1] == b'"' && bytes[i + 2] == b'"' {
                    has_triple_quote = true;
                    i += 3;
                } else {
                    i += 1;
                }
            }
            b'\t' => {
                i += 1;
            }
            b'\n' => {
                if !has_newline {
                    if is_all_ws(&bytes[..i]) {
                        return BlockKind::NotPrintable;
                    }
                    has_newline = true;
                }
                if let Some(&next) = bytes.get(i + 1)
                    && next != b' '
                    && next != b'\t'
                    && next != b'\n'
                {
                    has_zero_indent_after_first = true;
                }
                last_nl = i;
                i += 1;
            }
            _ => return BlockKind::NotPrintable,
        }
        i = scan_block_print_special(bytes, i);
        if i >= len {
            break;
        }
    }

    if !has_newline {
        return if matches!(bytes[0], b' ' | b'\t') {
            if is_all_ws(bytes) {
                BlockKind::NotPrintable
            } else {
                BlockKind::SingleLine { has_triple_quote }
            }
        } else if !has_triple_quote {
            BlockKind::PlainSingleLine
        } else {
            BlockKind::SingleLine {
                has_triple_quote: true,
            }
        };
    }

    if is_all_ws(&bytes[last_nl + 1..]) {
        return BlockKind::NotPrintable;
    }
    if matches!(bytes[0], b' ' | b'\t') && !has_zero_indent_after_first {
        return BlockKind::NotPrintable;
    }
    BlockKind::MultiLine { has_triple_quote }
}

#[inline]
fn is_all_ws(bytes: &[u8]) -> bool {
    bytes.iter().all(|&b| b == b' ' || b == b'\t')
}

/// A validated ASCII byte (`< 0x80`), guaranteeing that appending it to a
/// UTF-8 byte buffer preserves UTF-8 validity without runtime re-validation.
#[derive(Clone, Copy)]
struct AsciiByte(u8);

impl AsciiByte {
    #[inline]
    const fn new(b: u8) -> Self {
        assert!(b.is_ascii(), "expected ASCII byte");
        Self(b)
    }

    #[inline]
    const fn as_u8(self) -> u8 {
        self.0
    }
}

/// Output sink abstraction allowing `print_document*` to write UTF-8 bytes
/// directly into a staged byte buffer (bypassing per-identifier UTF-8
/// re-validation on `CompactStr` and per-char UTF-8 encoding) while
/// `fmt::Display` writes into any `fmt::Formatter`.
///
/// Every method accepts only statically valid UTF-8 (`&str`, `&CompactStr`,
/// [`AsciiByte`], or a Unicode scalar code point for `\uXXXX`), so
/// [`BufferedSink::into_string`] never relies on unchecked `&[u8]` inputs.
trait Sink {
    fn write_str(&mut self, s: &str);
    fn write_compact(&mut self, s: &CompactStr);
    fn write_compact_and_byte(&mut self, s: &CompactStr, suffix: AsciiByte);
    fn write_ascii(&mut self, b: AsciiByte);
    fn write_unicode_escape(&mut self, code: u32);

    #[inline]
    fn write_wrapped_str(&mut self, prefix: &str, s: &str, suffix: &str) {
        self.write_str(prefix);
        self.write_str(s);
        self.write_str(suffix);
    }

    #[inline]
    fn write_quoted_compact(&mut self, s: &CompactStr) {
        self.write_wrapped_str("\"", s.as_str(), "\"");
    }

    #[inline]
    fn write_prefixed_compact(&mut self, prefix: &str, s: &CompactStr) {
        self.write_str(prefix);
        self.write_compact(s);
    }

    #[inline]
    fn write_indented_typed_field(
        &mut self,
        name: &CompactStr,
        ty_name: &CompactStr,
        non_null: bool,
    ) {
        self.write_str("\n  ");
        self.write_compact(name);
        self.write_str(": ");
        if non_null {
            self.write_compact_and_byte(ty_name, AsciiByte::new(b'!'));
        } else {
            self.write_compact(ty_name);
        }
    }

    #[inline]
    fn write_inline_typed_field(
        &mut self,
        name: &CompactStr,
        ty_name: &CompactStr,
        non_null: bool,
        compact: bool,
    ) {
        self.write_compact(name);
        self.write_str(if compact { ":" } else { ": " });
        if non_null {
            self.write_compact_and_byte(ty_name, AsciiByte::new(b'!'));
        } else {
            self.write_compact(ty_name);
        }
    }

    #[inline]
    fn write_list_named_type(
        &mut self,
        name: &CompactStr,
        item_non_null: bool,
        list_non_null: bool,
    ) {
        self.write_ascii(AsciiByte::new(b'['));
        if item_non_null {
            self.write_compact_and_byte(name, AsciiByte::new(b'!'));
        } else {
            self.write_compact(name);
        }
        if list_non_null {
            self.write_str("]!");
        } else {
            self.write_ascii(AsciiByte::new(b']'));
        }
    }
}

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

/// Fixed-size staged byte sink that coalesces tiny writes (identifiers,
/// punctuators, indentation) in L1 cache and avoids per-token `memcpy` calls
/// and `Vec` capacity checks.
///
/// Documents that fit inside [`STAGE_CAP`] never flush and allocate their exact
/// final byte length once in [`Self::into_string`]; larger documents reserve
/// `estimated_cap` once on the first flush.
///
/// Invariant: every write method accepts only valid UTF-8 (`&str`,
/// `&CompactStr`, [`AsciiByte`], or ASCII `\uXXXX` escapes), so
/// [`Self::into_string`] converts the accumulated `Vec<u8>` directly to a
/// `String` without re-validating the entire output.
struct BufferedSink<'a> {
    out: Vec<u8>,
    estimated_cap: usize,
    stage: &'a mut [u8; STAGE_CAP],
    pos: usize,
}

impl<'a> BufferedSink<'a> {
    #[inline]
    fn new(stage: &'a mut [u8; STAGE_CAP], estimated_cap: usize) -> Self {
        Self {
            out: Vec::new(),
            estimated_cap,
            stage,
            pos: 0,
        }
    }

    #[cold]
    #[inline(never)]
    fn flush(&mut self) {
        let pos = self.pos.min(STAGE_CAP);
        if self.out.is_empty() {
            self.out.reserve(self.estimated_cap.max(pos));
        }
        self.out.extend_from_slice(&self.stage[..pos]);
        self.pos = 0;
    }

    #[cold]
    #[inline(never)]
    fn write_str_slow(&mut self, s: &str) {
        let bytes = s.as_bytes();
        let pos = self.pos.min(STAGE_CAP);
        if self.out.is_empty() {
            self.out.reserve(self.estimated_cap.max(pos + bytes.len()));
        }
        if pos > 0 {
            self.out.extend_from_slice(&self.stage[..pos]);
            self.pos = 0;
        }
        if bytes.len() <= STAGE_CAP / 2 {
            self.stage[..bytes.len()].copy_from_slice(bytes);
            self.pos = bytes.len();
        } else {
            self.out.extend_from_slice(bytes);
        }
    }

    #[cold]
    #[inline(never)]
    fn write_indented_typed_field_slow(
        &mut self,
        name: &CompactStr,
        ty_name: &CompactStr,
        non_null: bool,
    ) {
        self.write_str("\n  ");
        self.write_compact(name);
        self.write_str(": ");
        if non_null {
            self.write_compact_and_byte(ty_name, AsciiByte::new(b'!'));
        } else {
            self.write_compact(ty_name);
        }
    }

    #[cold]
    #[inline(never)]
    fn write_inline_typed_field_slow(
        &mut self,
        name: &CompactStr,
        ty_name: &CompactStr,
        non_null: bool,
        compact: bool,
    ) {
        self.write_compact(name);
        self.write_str(if compact { ":" } else { ": " });
        if non_null {
            self.write_compact_and_byte(ty_name, AsciiByte::new(b'!'));
        } else {
            self.write_compact(ty_name);
        }
    }

    #[cold]
    #[inline(never)]
    fn write_list_named_type_slow(
        &mut self,
        name: &CompactStr,
        item_non_null: bool,
        list_non_null: bool,
    ) {
        self.write_ascii(AsciiByte::new(b'['));
        if item_non_null {
            self.write_compact_and_byte(name, AsciiByte::new(b'!'));
        } else {
            self.write_compact(name);
        }
        if list_non_null {
            self.write_str("]!");
        } else {
            self.write_ascii(AsciiByte::new(b']'));
        }
    }

    #[cold]
    #[inline(never)]
    fn write_wrapped_str_slow(&mut self, prefix: &str, s: &str, suffix: &str) {
        self.write_str(prefix);
        self.write_str(s);
        self.write_str(suffix);
    }

    #[cold]
    #[inline(never)]
    fn write_prefixed_compact_slow(&mut self, prefix: &str, s: &CompactStr) {
        self.write_str(prefix);
        self.write_compact(s);
    }

    #[cold]
    #[inline(never)]
    fn write_compact_heap(&mut self, s: &CompactStr) {
        self.write_str(s.as_str());
    }

    #[cold]
    #[inline(never)]
    fn write_compact_heap_and_byte(&mut self, s: &CompactStr, suffix: AsciiByte) {
        self.write_str(s.as_str());
        self.write_ascii(suffix);
    }

    #[inline]
    #[allow(unsafe_code)]
    fn into_string(mut self) -> String {
        let pos = self.pos.min(STAGE_CAP);
        let bytes = if self.out.is_empty() {
            self.stage[..pos].to_vec()
        } else {
            if pos > 0 {
                self.out.extend_from_slice(&self.stage[..pos]);
            }
            self.out
        };
        debug_assert!(std::str::from_utf8(&bytes).is_ok());
        // SAFETY: Every write method on `BufferedSink` only accepts valid UTF-8
        // (`&str`, `&CompactStr`, `AsciiByte`, or ASCII `\uXXXX` escapes), so
        // `stage[..pos]` and `out` contain exclusively valid UTF-8 bytes.
        unsafe { String::from_utf8_unchecked(bytes) }
    }
}

impl Sink for BufferedSink<'_> {
    #[inline]
    fn write_str(&mut self, s: &str) {
        let bytes = s.as_bytes();
        let len = bytes.len();
        let pos = self.pos;
        if pos <= STAGE_CAP && len <= STAGE_CAP - pos {
            self.stage[pos..pos + len].copy_from_slice(bytes);
            self.pos = pos + len;
        } else {
            self.write_str_slow(s);
        }
    }

    #[inline]
    fn write_compact(&mut self, s: &CompactStr) {
        if let Some((len, inline_buf)) = s.as_inline() {
            let mut pos = self.pos;
            if pos > STAGE_CAP - INLINE_CAP {
                self.flush();
                pos = 0;
            }
            self.stage[pos..pos + INLINE_CAP].copy_from_slice(inline_buf);
            self.pos = pos + len.min(INLINE_CAP);
        } else {
            self.write_compact_heap(s);
        }
    }

    #[inline]
    fn write_compact_and_byte(&mut self, s: &CompactStr, suffix: AsciiByte) {
        if let Some((len, inline_buf)) = s.as_inline() {
            let mut pos = self.pos;
            if pos > STAGE_CAP - (INLINE_CAP + 1) {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos..pos + INLINE_CAP].copy_from_slice(inline_buf);
            let end = pos + len.min(INLINE_CAP);
            stage[end] = suffix.as_u8();
            self.pos = end + 1;
        } else {
            self.write_compact_heap_and_byte(s, suffix);
        }
    }

    #[inline]
    fn write_quoted_compact(&mut self, s: &CompactStr) {
        const MAX_NEEDED: usize = 1 + INLINE_CAP + 1;
        if let Some((len, inline_buf)) = s.as_inline() {
            let mut pos = self.pos;
            if pos > STAGE_CAP - MAX_NEEDED {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos] = b'"';
            pos += 1;
            stage[pos..pos + INLINE_CAP].copy_from_slice(inline_buf);
            let end = pos + len.min(INLINE_CAP);
            stage[end] = b'"';
            self.pos = end + 1;
        } else {
            self.write_wrapped_str("\"", s.as_str(), "\"");
        }
    }

    #[inline]
    fn write_wrapped_str(&mut self, prefix: &str, s: &str, suffix: &str) {
        let p_bytes = prefix.as_bytes();
        let s_bytes = s.as_bytes();
        let suf_bytes = suffix.as_bytes();
        let total = p_bytes
            .len()
            .saturating_add(s_bytes.len())
            .saturating_add(suf_bytes.len());
        let mut pos = self.pos;
        if total <= STAGE_CAP {
            if pos > STAGE_CAP - total {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos..pos + p_bytes.len()].copy_from_slice(p_bytes);
            pos += p_bytes.len();
            stage[pos..pos + s_bytes.len()].copy_from_slice(s_bytes);
            pos += s_bytes.len();
            stage[pos..pos + suf_bytes.len()].copy_from_slice(suf_bytes);
            self.pos = pos + suf_bytes.len();
        } else {
            self.write_wrapped_str_slow(prefix, s, suffix);
        }
    }

    #[inline]
    fn write_prefixed_compact(&mut self, prefix: &str, s: &CompactStr) {
        let p_bytes = prefix.as_bytes();
        let max_needed = p_bytes.len().saturating_add(INLINE_CAP);
        if let Some((slen, sbuf)) = s.as_inline()
            && max_needed <= STAGE_CAP
        {
            let mut pos = self.pos;
            if pos > STAGE_CAP - max_needed {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos..pos + p_bytes.len()].copy_from_slice(p_bytes);
            pos += p_bytes.len();
            stage[pos..pos + INLINE_CAP].copy_from_slice(sbuf);
            self.pos = pos + slen.min(INLINE_CAP);
        } else {
            self.write_prefixed_compact_slow(prefix, s);
        }
    }

    #[inline]
    fn write_indented_typed_field(
        &mut self,
        name: &CompactStr,
        ty_name: &CompactStr,
        non_null: bool,
    ) {
        const MAX_NEEDED: usize = 3 + INLINE_CAP + 2 + INLINE_CAP + 1;
        if let (Some((nlen, nbuf)), Some((tlen, tbuf))) = (name.as_inline(), ty_name.as_inline()) {
            let mut pos = self.pos;
            if pos > STAGE_CAP - MAX_NEEDED {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos..pos + 3].copy_from_slice(b"\n  ");
            pos += 3;
            stage[pos..pos + INLINE_CAP].copy_from_slice(nbuf);
            pos += nlen.min(INLINE_CAP);
            stage[pos..pos + 2].copy_from_slice(b": ");
            pos += 2;
            stage[pos..pos + INLINE_CAP].copy_from_slice(tbuf);
            pos += tlen.min(INLINE_CAP);
            if non_null {
                stage[pos] = b'!';
                pos += 1;
            }
            self.pos = pos;
        } else {
            self.write_indented_typed_field_slow(name, ty_name, non_null);
        }
    }

    #[inline]
    fn write_inline_typed_field(
        &mut self,
        name: &CompactStr,
        ty_name: &CompactStr,
        non_null: bool,
        compact: bool,
    ) {
        const MAX_NEEDED: usize = INLINE_CAP + 2 + INLINE_CAP + 1;
        if let (Some((nlen, nbuf)), Some((tlen, tbuf))) = (name.as_inline(), ty_name.as_inline()) {
            let mut pos = self.pos;
            if pos > STAGE_CAP - MAX_NEEDED {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos..pos + INLINE_CAP].copy_from_slice(nbuf);
            pos += nlen.min(INLINE_CAP);
            if compact {
                stage[pos] = b':';
                pos += 1;
            } else {
                stage[pos..pos + 2].copy_from_slice(b": ");
                pos += 2;
            }
            stage[pos..pos + INLINE_CAP].copy_from_slice(tbuf);
            pos += tlen.min(INLINE_CAP);
            if non_null {
                stage[pos] = b'!';
                pos += 1;
            }
            self.pos = pos;
        } else {
            self.write_inline_typed_field_slow(name, ty_name, non_null, compact);
        }
    }

    #[inline]
    fn write_list_named_type(
        &mut self,
        name: &CompactStr,
        item_non_null: bool,
        list_non_null: bool,
    ) {
        const MAX_NEEDED: usize = 1 + INLINE_CAP + 3;
        if let Some((nlen, nbuf)) = name.as_inline() {
            let mut pos = self.pos;
            if pos > STAGE_CAP - MAX_NEEDED {
                self.flush();
                pos = 0;
            }
            let stage = &mut *self.stage;
            stage[pos] = b'[';
            pos += 1;
            stage[pos..pos + INLINE_CAP].copy_from_slice(nbuf);
            pos += nlen.min(INLINE_CAP);
            if item_non_null {
                stage[pos] = b'!';
                pos += 1;
            }
            stage[pos] = b']';
            pos += 1;
            if list_non_null {
                stage[pos] = b'!';
                pos += 1;
            }
            self.pos = pos;
        } else {
            self.write_list_named_type_slow(name, item_non_null, list_non_null);
        }
    }

    #[inline]
    fn write_ascii(&mut self, b: AsciiByte) {
        let mut pos = self.pos;
        if pos >= STAGE_CAP {
            self.flush();
            pos = 0;
        }
        self.stage[pos] = b.as_u8();
        self.pos = pos + 1;
    }

    #[cold]
    #[inline(never)]
    fn write_unicode_escape(&mut self, code: u32) {
        let esc = [
            b'\\',
            b'u',
            HEX_UPPER[((code >> 12) & 0xF) as usize],
            HEX_UPPER[((code >> 8) & 0xF) as usize],
            HEX_UPPER[((code >> 4) & 0xF) as usize],
            HEX_UPPER[(code & 0xF) as usize],
        ];
        let mut pos = self.pos;
        if pos > STAGE_CAP - esc.len() {
            self.flush();
            pos = 0;
        }
        self.stage[pos..pos + esc.len()].copy_from_slice(&esc);
        self.pos = pos + esc.len();
    }
}

impl Sink for Vec<u8> {
    #[inline]
    fn write_str(&mut self, s: &str) {
        self.extend_from_slice(s.as_bytes());
    }

    #[inline]
    fn write_compact(&mut self, s: &CompactStr) {
        self.extend_from_slice(s.as_bytes());
    }

    #[inline]
    fn write_compact_and_byte(&mut self, s: &CompactStr, suffix: AsciiByte) {
        self.extend_from_slice(s.as_bytes());
        self.push(suffix.as_u8());
    }

    #[inline]
    fn write_ascii(&mut self, b: AsciiByte) {
        self.push(b.as_u8());
    }

    #[cold]
    #[inline(never)]
    fn write_unicode_escape(&mut self, code: u32) {
        let esc = [
            b'\\',
            b'u',
            HEX_UPPER[((code >> 12) & 0xF) as usize],
            HEX_UPPER[((code >> 8) & 0xF) as usize],
            HEX_UPPER[((code >> 4) & 0xF) as usize],
            HEX_UPPER[(code & 0xF) as usize],
        ];
        self.extend_from_slice(&esc);
    }
}

/// Formatter-backed sink that records the first [`fmt::Error`] and
/// short-circuits all subsequent writes so [`fmt::Display`] propagates errors.
enum FmtSink<'a, 'b> {
    Open(&'a mut fmt::Formatter<'b>),
    Failed(fmt::Error),
}

impl<'a, 'b> FmtSink<'a, 'b> {
    #[inline]
    fn new(fmt: &'a mut fmt::Formatter<'b>) -> Self {
        Self::Open(fmt)
    }

    #[inline]
    fn finish(self) -> fmt::Result {
        match self {
            Self::Open(_) => Ok(()),
            Self::Failed(err) => Err(err),
        }
    }

    #[inline]
    fn write(&mut self, f: impl FnOnce(&mut fmt::Formatter<'b>) -> fmt::Result) {
        if let Self::Open(fmt) = self
            && let Err(err) = f(fmt)
        {
            *self = Self::Failed(err);
        }
    }
}

impl Sink for FmtSink<'_, '_> {
    #[inline]
    fn write_str(&mut self, s: &str) {
        self.write(|f| fmt::Write::write_str(f, s));
    }

    #[inline]
    fn write_compact(&mut self, s: &CompactStr) {
        self.write(|f| fmt::Write::write_str(f, s.as_str()));
    }

    #[inline]
    fn write_compact_and_byte(&mut self, s: &CompactStr, suffix: AsciiByte) {
        self.write(|f| {
            fmt::Write::write_str(f, s.as_str())?;
            fmt::Write::write_char(f, char::from(suffix.as_u8()))
        });
    }

    #[inline]
    fn write_ascii(&mut self, b: AsciiByte) {
        self.write(|f| fmt::Write::write_char(f, char::from(b.as_u8())));
    }

    #[cold]
    #[inline(never)]
    fn write_unicode_escape(&mut self, code: u32) {
        self.write(|f| write!(f, "\\u{code:04X}"));
    }
}

struct Printer<S: Sink, const COMPACT: bool, const DEFAULT_INDENT: bool> {
    out: S,
    indent: &'static str,
    indent_level: usize,
}

impl<S: Sink, const COMPACT: bool, const DEFAULT_INDENT: bool> Printer<S, COMPACT, DEFAULT_INDENT> {
    #[inline]
    fn new(out: S, indent: &'static str) -> Self {
        Self {
            out,
            indent,
            indent_level: 0,
        }
    }

    #[inline]
    fn into_sink(self) -> S {
        self.out
    }

    #[inline]
    fn write_str(&mut self, s: &str) {
        self.out.write_str(s);
    }

    #[inline]
    fn write_compact(&mut self, s: &CompactStr) {
        self.out.write_compact(s);
    }

    #[inline]
    fn write_compact_and_byte(&mut self, s: &CompactStr, suffix: u8) {
        self.out.write_compact_and_byte(s, AsciiByte::new(suffix));
    }

    #[inline]
    fn write_ascii(&mut self, b: u8) {
        self.out.write_ascii(AsciiByte::new(b));
    }

    #[inline]
    fn write_indent(&mut self) {
        if !COMPACT {
            if DEFAULT_INDENT {
                let level = self.indent_level;
                if level == 0 {
                    // Nothing to emit.
                } else if level <= MAX_FAST_INDENT {
                    self.write_str(&NEWLINE_SPACES[1..=level * 2]);
                } else {
                    for _ in 0..level {
                        self.write_str("  ");
                    }
                }
            } else {
                for _ in 0..self.indent_level {
                    self.write_str(self.indent);
                }
            }
        }
    }

    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn write_newline_indent(&mut self) {
        if COMPACT {
            self.write_ascii(b' ');
        } else if DEFAULT_INDENT {
            let level = self.indent_level;
            if level <= MAX_FAST_INDENT {
                self.write_str(&NEWLINE_SPACES[..=level * 2]);
            } else {
                self.write_newline_indent_slow();
            }
        } else {
            self.write_newline_indent_slow();
        }
    }

    #[inline(never)]
    fn write_newline_indent_slow(&mut self) {
        self.write_ascii(b'\n');
        let unit = if DEFAULT_INDENT { "  " } else { self.indent };
        for _ in 0..self.indent_level {
            self.write_str(unit);
        }
    }

    fn print_document(&mut self, doc: &Document) {
        for (i, def) in doc.definitions.iter().enumerate() {
            if i > 0 {
                if COMPACT {
                    self.write_ascii(b' ');
                } else {
                    self.write_str("\n\n");
                }
            }
            self.print_definition(def);
        }
        if !COMPACT && !doc.definitions.is_empty() {
            self.write_ascii(b'\n');
        }
    }

    fn print_definition(&mut self, def: &Definition) {
        match def {
            Definition::Operation(op) => self.print_operation(op),
            Definition::Fragment(frag) => self.print_fragment_definition(frag),
            Definition::Schema(schema) => self.print_schema_definition(schema),
            Definition::Type(ty) => self.print_type_definition(ty),
            Definition::Directive(dir) => self.print_directive_definition(dir),
            Definition::SchemaExtension(ext) => self.print_schema_extension(ext),
            Definition::TypeExtension(ext) => self.print_type_extension(ext),
            Definition::DirectiveExtension(ext) => self.print_directive_extension(ext),
        }
    }

    // -------------------------------------------------------------------------
    // Executable Definitions
    // -------------------------------------------------------------------------

    fn print_operation(&mut self, op: &OperationDefinition) {
        let is_shorthand = op.shorthand
            && op.description.is_none()
            && op.operation_type == OperationType::Query
            && op.name.is_none()
            && op.variable_definitions.is_empty()
            && op.directives.is_empty();

        if !is_shorthand {
            self.print_description(op.description.as_ref());
            self.write_str(op.operation_type.as_str());
            if let Some(name) = &op.name {
                self.write_ascii(b' ');
                self.write_compact(&name.value);
            }
            self.print_variable_definitions(&op.variable_definitions);
            self.print_directives(&op.directives);
            self.write_ascii(b' ');
        }
        self.print_selection_set(&op.selection_set);
    }

    fn print_variable_definitions(&mut self, vars: &[VariableDefinition]) {
        if vars.is_empty() {
            return;
        }
        let multiline = !COMPACT && vars.iter().any(|v| v.description.is_some());
        self.write_ascii(b'(');
        if multiline {
            self.indent_level += 1;
            for var in vars {
                self.write_newline_indent();
                self.print_variable_definition(var);
            }
            self.indent_level -= 1;
            self.write_newline_indent();
        } else {
            for (i, var) in vars.iter().enumerate() {
                if i > 0 {
                    self.write_str(if COMPACT { "," } else { ", " });
                }
                self.print_variable_definition(var);
            }
        }
        self.write_ascii(b')');
    }

    fn print_variable_definition(&mut self, var: &VariableDefinition) {
        self.print_description(var.description.as_ref());
        self.write_ascii(b'$');
        self.write_compact(&var.name.value);
        self.write_str(if COMPACT { ":" } else { ": " });
        self.print_type(&var.ty);
        if let Some(default) = &var.default_value {
            self.write_str(if COMPACT { "=" } else { " = " });
            self.print_value(default);
        }
        self.print_directives(&var.directives);
    }

    fn print_selection_set(&mut self, set: &SelectionSet) {
        self.write_ascii(b'{');
        if set.selections.is_empty() {
            self.write_ascii(b'}');
            return;
        }
        self.indent_level += 1;
        for (i, sel) in set.selections.iter().enumerate() {
            if let Selection::Field(f) = sel
                && f.alias.is_none()
                && f.arguments.is_empty()
                && f.directives.is_empty()
                && f.selection_set.is_none()
            {
                if COMPACT {
                    if i > 0 {
                        self.out.write_prefixed_compact(" ", &f.name.value);
                    } else {
                        self.write_compact(&f.name.value);
                    }
                    continue;
                } else if DEFAULT_INDENT {
                    match self.indent_level {
                        1 => {
                            self.out.write_prefixed_compact("\n  ", &f.name.value);
                            continue;
                        }
                        2 => {
                            self.out.write_prefixed_compact("\n    ", &f.name.value);
                            continue;
                        }
                        3 => {
                            self.out.write_prefixed_compact("\n      ", &f.name.value);
                            continue;
                        }
                        _ => {}
                    }
                }
            }
            if COMPACT {
                if i > 0 {
                    self.write_ascii(b' ');
                }
            } else {
                self.write_newline_indent();
            }
            self.print_selection(sel);
        }
        self.indent_level -= 1;
        if !COMPACT {
            self.write_newline_indent();
        }
        self.write_ascii(b'}');
    }

    #[inline]
    fn print_selection(&mut self, sel: &Selection) {
        match sel {
            Selection::Field(f) => self.print_field(f),
            Selection::FragmentSpread(s) => self.print_fragment_spread(s),
            Selection::InlineFragment(i) => self.print_inline_fragment(i),
        }
    }

    fn print_field(&mut self, field: &Field) {
        if let Some(alias) = &field.alias {
            self.write_compact(&alias.value);
            self.write_str(if COMPACT { ":" } else { ": " });
        }
        self.write_compact(&field.name.value);
        if !field.arguments.is_empty() {
            self.print_arguments(&field.arguments);
        }
        if !field.directives.is_empty() {
            self.print_directives(&field.directives);
        }
        if let Some(ss) = &field.selection_set {
            if !COMPACT {
                self.write_ascii(b' ');
            }
            self.print_selection_set(ss);
        }
    }

    fn print_arguments(&mut self, args: &[Argument]) {
        if args.is_empty() {
            return;
        }
        self.write_ascii(b'(');
        for (i, arg) in args.iter().enumerate() {
            if i > 0 {
                self.write_str(if COMPACT { "," } else { ", " });
            }
            self.write_compact(&arg.name.value);
            self.write_str(if COMPACT { ":" } else { ": " });
            self.print_value(&arg.value);
        }
        self.write_ascii(b')');
    }

    fn print_fragment_spread(&mut self, spread: &FragmentSpread) {
        self.write_str("...");
        self.write_compact(&spread.name.value);
        if !spread.directives.is_empty() {
            self.print_directives(&spread.directives);
        }
    }

    fn print_inline_fragment(&mut self, frag: &InlineFragment) {
        self.write_str("...");
        if let Some(tc) = &frag.type_condition {
            self.write_str(" on ");
            self.write_compact(&tc.value);
        }
        if !frag.directives.is_empty() {
            self.print_directives(&frag.directives);
        }
        if !COMPACT || frag.type_condition.is_some() || !frag.directives.is_empty() {
            self.write_ascii(b' ');
        }
        self.print_selection_set(&frag.selection_set);
    }

    fn print_fragment_definition(&mut self, frag: &FragmentDefinition) {
        self.print_description(frag.description.as_ref());
        self.write_str("fragment ");
        self.write_compact(&frag.name.value);
        self.write_str(" on ");
        self.write_compact(&frag.type_condition.value);
        self.print_directives(&frag.directives);
        self.write_ascii(b' ');
        self.print_selection_set(&frag.selection_set);
    }

    // -------------------------------------------------------------------------
    // Values, Types & Directives
    // -------------------------------------------------------------------------

    fn print_value(&mut self, value: &Value) {
        match &value.kind {
            ValueKind::Variable(name) => {
                self.write_ascii(b'$');
                self.write_compact(&name.value);
            }
            ValueKind::Int(raw) | ValueKind::Float(raw) => self.write_compact(raw),
            ValueKind::String(sv) => self.print_string_value(sv),
            ValueKind::Boolean(b) => self.write_str(if *b { "true" } else { "false" }),
            ValueKind::Null => self.write_str("null"),
            ValueKind::Enum(name) => self.write_compact(&name.value),
            ValueKind::List(items) => {
                self.write_ascii(b'[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        self.write_str(if COMPACT { "," } else { ", " });
                    }
                    self.print_value(item);
                }
                self.write_ascii(b']');
            }
            ValueKind::Object(fields) => {
                self.write_ascii(b'{');
                for (i, field) in fields.iter().enumerate() {
                    if i > 0 {
                        self.write_str(if COMPACT { "," } else { ", " });
                    } else if !COMPACT {
                        self.write_ascii(b' ');
                    }
                    self.write_compact(&field.name.value);
                    self.write_str(if COMPACT { ":" } else { ": " });
                    self.print_value(&field.value);
                }
                if !fields.is_empty() && !COMPACT {
                    self.write_ascii(b' ');
                }
                self.write_ascii(b'}');
            }
        }
    }

    #[inline]
    fn print_type(&mut self, ty: &Type) {
        match ty {
            Type::Named(name) => self.write_compact(&name.value),
            Type::NonNullNamed { name, .. } => {
                self.write_compact_and_byte(&name.value, b'!');
            }
            Type::List { inner, .. } => self.print_list_type::<false>(inner),
            Type::NonNullList { inner, .. } => self.print_list_type::<true>(inner),
        }
    }

    /// Print `[inner]` or, when `NON_NULL`, `[inner]!`.
    ///
    /// `NON_NULL` is a const parameter so each arm of [`Self::print_type`] keeps
    /// its own straight-line store sequence: a runtime flag here merged the two
    /// and cost ~20% on printing SDL.
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn print_list_type<const NON_NULL: bool>(&mut self, inner: &Type) {
        match inner {
            Type::Named(name) => self.out.write_list_named_type(&name.value, false, NON_NULL),
            Type::NonNullNamed { name, .. } => {
                self.out.write_list_named_type(&name.value, true, NON_NULL);
            }
            Type::List { .. } | Type::NonNullList { .. } => {
                self.write_ascii(b'[');
                self.print_nested_type(inner);
                self.write_str(if NON_NULL { "]!" } else { "]" });
            }
        }
    }

    /// Out-of-line recursion point for lists of lists.
    #[inline(never)]
    fn print_nested_type(&mut self, ty: &Type) {
        self.print_type(ty);
    }

    #[inline]
    fn print_directives(&mut self, directives: &[Directive]) {
        for dir in directives {
            self.out.write_prefixed_compact(" @", &dir.name.value);
            if !dir.arguments.is_empty() {
                self.print_arguments(&dir.arguments);
            }
        }
    }

    #[inline]
    fn print_description(&mut self, desc: Option<&StringValue>) {
        let Some(sv) = desc else {
            return;
        };
        self.print_string_value(sv);
        self.write_newline_indent();
    }

    fn print_string_value(&mut self, sv: &StringValue) {
        let s = sv.value.as_str();
        let bytes = s.as_bytes();
        if sv.block && !COMPACT {
            if bytes.is_empty() {
                self.write_str("\"\"\"\"\"\"");
                return;
            }
            match analyze_block_bytes(bytes) {
                BlockKind::PlainSingleLine => {
                    if DEFAULT_INDENT && self.indent_level == 0 {
                        self.out.write_wrapped_str("\"\"\"\n", s, "\n\"\"\"");
                    } else if DEFAULT_INDENT && self.indent_level == 1 {
                        self.out.write_wrapped_str("\"\"\"\n  ", s, "\n  \"\"\"");
                    } else {
                        self.write_str("\"\"\"");
                        self.write_newline_indent();
                        self.write_str(s);
                        self.write_newline_indent();
                        self.write_str("\"\"\"");
                    }
                }
                BlockKind::SingleLine { has_triple_quote } => {
                    let has_leading_space = matches!(bytes[0], b' ' | b'\t');
                    if has_leading_space {
                        let has_trailing = matches!(bytes[bytes.len() - 1], b'"' | b'\\');
                        self.write_str("\"\"\"");
                        if has_triple_quote {
                            self.write_block_line_escaped(s);
                        } else {
                            self.write_str(s);
                        }
                        if has_trailing {
                            self.write_newline_indent();
                        }
                        self.write_str("\"\"\"");
                    } else {
                        self.write_str("\"\"\"");
                        self.write_newline_indent();
                        if has_triple_quote {
                            self.write_block_line_escaped(s);
                        } else {
                            self.write_str(s);
                        }
                        self.write_newline_indent();
                        self.write_str("\"\"\"");
                    }
                }
                BlockKind::MultiLine { has_triple_quote } => {
                    self.write_block_string_multiline(s, has_triple_quote);
                }
                BlockKind::NotPrintable => {
                    self.write_quoted_compact(&sv.value);
                }
            }
        } else {
            self.write_quoted_compact(&sv.value);
        }
    }

    #[inline]
    fn write_quoted_compact(&mut self, s: &CompactStr) {
        let str_val = s.as_str();
        let i = scan_quoted_safe(str_val.as_bytes());
        if i == str_val.len() {
            self.out.write_quoted_compact(s);
            return;
        }
        self.write_quoted_str_escaped(str_val, i);
    }

    fn write_quoted_str(&mut self, s: &str) {
        let i = scan_quoted_safe(s.as_bytes());
        if i == s.len() {
            self.out.write_wrapped_str("\"", s, "\"");
            return;
        }
        self.write_quoted_str_escaped(s, i);
    }

    #[cold]
    #[inline(never)]
    fn write_quoted_str_escaped(&mut self, s: &str, mut i: usize) {
        let bytes = s.as_bytes();
        let len = bytes.len();
        self.write_ascii(b'"');
        let mut chunk_start = 0usize;
        while i < len {
            if QUOTED_SAFE[bytes[i] as usize] {
                i += 1;
                continue;
            }
            let b = bytes[i];
            if b >= 0x80 {
                // Only C1 control characters U+0080..=U+009F (UTF-8: 0xC2 0x80..=0x9F) need escaping.
                if b != 0xC2 || i + 1 >= len || !(0x80..=0x9F).contains(&bytes[i + 1]) {
                    i += 1;
                    continue;
                }
                if i > chunk_start {
                    self.write_str(&s[chunk_start..i]);
                }
                self.out.write_unicode_escape(u32::from(bytes[i + 1]));
                i += 2;
                chunk_start = i;
                continue;
            }

            if i > chunk_start {
                self.write_str(&s[chunk_start..i]);
            }
            match b {
                b'"' => self.write_str("\\\""),
                b'\\' => self.write_str("\\\\"),
                0x08 => self.write_str("\\b"),
                0x0C => self.write_str("\\f"),
                b'\n' => self.write_str("\\n"),
                b'\r' => self.write_str("\\r"),
                b'\t' => self.write_str("\\t"),
                _ => self.out.write_unicode_escape(u32::from(b)),
            }
            i += 1;
            chunk_start = i;
        }

        if chunk_start < len {
            self.write_str(&s[chunk_start..]);
        }
        self.write_ascii(b'"');
    }

    #[inline(never)]
    fn write_block_string_multiline(&mut self, s: &str, has_triple_quote: bool) {
        self.write_str("\"\"\"\n");
        let bytes = s.as_bytes();
        let len = bytes.len();
        let mut start = 0usize;
        loop {
            let nl = scan_until_lf(bytes, start);
            let line = &s[start..nl];
            if !line.is_empty() {
                self.write_indent();
                if has_triple_quote {
                    self.write_block_line_escaped(line);
                } else {
                    self.write_str(line);
                }
            }
            self.write_ascii(b'\n');
            if nl >= len {
                break;
            }
            start = nl + 1;
        }
        self.write_indent();
        self.write_str("\"\"\"");
    }

    #[inline(never)]
    fn write_block_line_escaped(&mut self, s: &str) {
        let bytes = s.as_bytes();
        let len = bytes.len();
        let mut chunk_start = 0usize;
        let mut i = 0usize;
        while i + 2 < len {
            i = scan_until_quote(bytes, i);
            if i + 2 >= len {
                break;
            }
            if bytes[i + 1] == b'"' && bytes[i + 2] == b'"' {
                if i > chunk_start {
                    self.write_str(&s[chunk_start..i]);
                }
                self.write_str("\\\"\"\"");
                i += 3;
                chunk_start = i;
            } else {
                i += 1;
            }
        }
        if chunk_start < len {
            self.write_str(&s[chunk_start..]);
        }
    }

    // -------------------------------------------------------------------------
    // Type System Definitions
    // -------------------------------------------------------------------------

    fn print_schema_definition(&mut self, schema: &SchemaDefinition) {
        self.print_description(schema.description.as_ref());
        self.write_str("schema");
        self.print_directives(&schema.directives);
        self.write_ascii(b' ');
        self.print_root_operation_types(&schema.root_operation_types);
    }

    fn print_root_operation_types(&mut self, ops: &[RootOperationTypeDefinition]) {
        self.write_ascii(b'{');
        if ops.is_empty() {
            self.write_ascii(b'}');
            return;
        }
        self.indent_level += 1;
        for (i, op) in ops.iter().enumerate() {
            if COMPACT {
                if i > 0 {
                    self.write_ascii(b' ');
                }
            } else {
                self.write_newline_indent();
            }
            self.write_str(op.operation_type.as_str());
            self.write_str(if COMPACT { ":" } else { ": " });
            self.write_compact(&op.type_name.value);
        }
        self.indent_level -= 1;
        if !COMPACT {
            self.write_newline_indent();
        }
        self.write_ascii(b'}');
    }

    fn print_type_definition(&mut self, def: &TypeDefinition) {
        match def {
            TypeDefinition::Scalar(s) => self.print_scalar_definition(s),
            TypeDefinition::Object(o) => self.print_object_definition(o),
            TypeDefinition::Interface(i) => self.print_interface_definition(i),
            TypeDefinition::Union(u) => self.print_union_definition(u),
            TypeDefinition::Enum(e) => self.print_enum_definition(e),
            TypeDefinition::InputObject(i) => self.print_input_object_definition(i),
        }
    }

    fn print_scalar_definition(&mut self, scalar: &ScalarTypeDefinition) {
        self.print_description(scalar.description.as_ref());
        self.write_str("scalar ");
        self.write_compact(&scalar.name.value);
        self.print_directives(&scalar.directives);
    }

    fn print_object_definition(&mut self, obj: &ObjectTypeDefinition) {
        self.print_description(obj.description.as_ref());
        self.out.write_prefixed_compact("type ", &obj.name.value);
        if !obj.interfaces.is_empty() {
            self.print_implements(&obj.interfaces);
        }
        if !obj.directives.is_empty() {
            self.print_directives(&obj.directives);
        }
        if !obj.fields.is_empty() {
            self.print_fields_definition(&obj.fields);
        }
    }

    fn print_interface_definition(&mut self, iface: &InterfaceTypeDefinition) {
        self.print_description(iface.description.as_ref());
        self.out
            .write_prefixed_compact("interface ", &iface.name.value);
        if !iface.interfaces.is_empty() {
            self.print_implements(&iface.interfaces);
        }
        if !iface.directives.is_empty() {
            self.print_directives(&iface.directives);
        }
        if !iface.fields.is_empty() {
            self.print_fields_definition(&iface.fields);
        }
    }

    fn print_implements(&mut self, implements: &[Name]) {
        if implements.is_empty() {
            return;
        }
        self.write_str(" implements ");
        for (i, name) in implements.iter().enumerate() {
            if i > 0 {
                self.write_str(" & ");
            }
            self.write_compact(&name.value);
        }
    }

    #[inline]
    fn print_typed_field_block<T>(
        &mut self,
        items: &[T],
        simple_parts: impl Fn(&T) -> Option<(&CompactStr, &CompactStr, bool)>,
        print_one: impl Fn(&mut Self, &T),
    ) {
        if items.is_empty() {
            return;
        }
        self.write_str(" {");
        self.indent_level += 1;
        let fast_indented = !COMPACT && DEFAULT_INDENT && self.indent_level == 1;
        for (i, item) in items.iter().enumerate() {
            if fast_indented && let Some((name, ty_name, non_null)) = simple_parts(item) {
                self.out.write_indented_typed_field(name, ty_name, non_null);
                continue;
            }
            if COMPACT {
                if i > 0 {
                    self.write_ascii(b' ');
                }
            } else {
                self.write_newline_indent();
            }
            print_one(self, item);
        }
        self.indent_level -= 1;
        if !COMPACT {
            self.write_newline_indent();
        }
        self.write_ascii(b'}');
    }

    fn print_fields_definition(&mut self, fields: &[FieldDefinition]) {
        self.print_typed_field_block(
            fields,
            |field| {
                (field.description.is_none()
                    && field.arguments.is_empty()
                    && field.directives.is_empty())
                .then(|| simple_named_type(&field.ty).map(|(ty, nn)| (&field.name.value, ty, nn)))
                .flatten()
            },
            Self::print_field_definition,
        );
    }

    fn print_field_definition(&mut self, field: &FieldDefinition) {
        self.print_description(field.description.as_ref());
        self.write_compact(&field.name.value);
        if !field.arguments.is_empty() {
            self.print_arguments_definition(&field.arguments);
        }
        self.write_str(if COMPACT { ":" } else { ": " });
        self.print_type(&field.ty);
        if !field.directives.is_empty() {
            self.print_directives(&field.directives);
        }
    }

    fn print_arguments_definition(&mut self, args: &[InputValueDefinition]) {
        if args.is_empty() {
            return;
        }

        let multiline = !COMPACT && args.iter().any(|a| a.description.is_some());

        self.write_ascii(b'(');
        if multiline {
            self.indent_level += 1;
            for arg in args {
                self.write_newline_indent();
                self.print_input_value_definition(arg);
            }
            self.indent_level -= 1;
            self.write_newline_indent();
        } else {
            for (i, arg) in args.iter().enumerate() {
                if i > 0 {
                    self.write_str(if COMPACT { "," } else { ", " });
                }
                self.print_input_value_definition(arg);
            }
        }
        self.write_ascii(b')');
    }

    fn print_input_value_definition(&mut self, arg: &InputValueDefinition) {
        self.print_description(arg.description.as_ref());
        match &arg.ty {
            Type::Named(ty_name) => {
                self.out
                    .write_inline_typed_field(&arg.name.value, &ty_name.value, false, COMPACT);
            }
            Type::NonNullNamed { name: ty_name, .. } => {
                self.out
                    .write_inline_typed_field(&arg.name.value, &ty_name.value, true, COMPACT);
            }
            other => {
                self.write_compact(&arg.name.value);
                self.write_str(if COMPACT { ":" } else { ": " });
                self.print_type(other);
            }
        }
        if let Some(default) = &arg.default_value {
            self.write_str(if COMPACT { "=" } else { " = " });
            self.print_value(default);
        }
        if !arg.directives.is_empty() {
            self.print_directives(&arg.directives);
        }
    }

    fn print_union_definition(&mut self, union_def: &UnionTypeDefinition) {
        self.print_description(union_def.description.as_ref());
        self.write_str("union ");
        self.write_compact(&union_def.name.value);
        self.print_directives(&union_def.directives);
        self.print_union_members(&union_def.member_types);
    }

    fn print_union_members(&mut self, members: &[Name]) {
        if members.is_empty() {
            return;
        }
        self.write_str(" = ");
        for (i, member) in members.iter().enumerate() {
            if i > 0 {
                self.write_str(" | ");
            }
            self.write_compact(&member.value);
        }
    }

    fn print_enum_definition(&mut self, enum_def: &EnumTypeDefinition) {
        self.print_description(enum_def.description.as_ref());
        self.out
            .write_prefixed_compact("enum ", &enum_def.name.value);
        self.print_directives(&enum_def.directives);
        self.print_enum_values(&enum_def.values);
    }

    fn print_enum_values(&mut self, values: &[EnumValueDefinition]) {
        if values.is_empty() {
            return;
        }
        self.write_str(" {");
        self.indent_level += 1;
        let fast_indented = !COMPACT && DEFAULT_INDENT && self.indent_level == 1;
        for (i, val) in values.iter().enumerate() {
            if fast_indented && val.description.is_none() && val.directives.is_empty() {
                self.out.write_prefixed_compact("\n  ", &val.name.value);
                continue;
            }
            if COMPACT {
                if i > 0 {
                    self.write_ascii(b' ');
                }
            } else {
                self.write_newline_indent();
            }
            self.print_description(val.description.as_ref());
            self.write_compact(&val.name.value);
            if !val.directives.is_empty() {
                self.print_directives(&val.directives);
            }
        }
        self.indent_level -= 1;
        if !COMPACT {
            self.write_newline_indent();
        }
        self.write_ascii(b'}');
    }

    fn print_input_object_definition(&mut self, input: &InputObjectTypeDefinition) {
        self.print_description(input.description.as_ref());
        self.out.write_prefixed_compact("input ", &input.name.value);
        if !input.directives.is_empty() {
            self.print_directives(&input.directives);
        }
        if !input.fields.is_empty() {
            self.print_input_fields(&input.fields);
        }
    }

    fn print_input_fields(&mut self, fields: &[InputValueDefinition]) {
        self.print_typed_field_block(
            fields,
            |field| {
                (field.description.is_none()
                    && field.default_value.is_none()
                    && field.directives.is_empty())
                .then(|| simple_named_type(&field.ty).map(|(ty, nn)| (&field.name.value, ty, nn)))
                .flatten()
            },
            Self::print_input_value_definition,
        );
    }

    fn print_directive_definition(&mut self, dir: &DirectiveDefinition) {
        self.print_description(dir.description.as_ref());
        self.write_str("directive @");
        self.write_compact(&dir.name.value);
        self.print_arguments_definition(&dir.arguments);
        self.print_directives(&dir.directives);
        if dir.repeatable {
            self.write_str(" repeatable");
        }
        self.write_str(" on ");
        for (i, loc) in dir.locations.iter().enumerate() {
            if i > 0 {
                self.write_str(" | ");
            }
            self.write_str(loc.kind.as_str());
        }
    }

    fn print_directive_extension(&mut self, ext: &DirectiveExtension) {
        self.write_str("extend directive @");
        self.write_compact(&ext.name.value);
        self.print_directives(&ext.directives);
    }

    // -------------------------------------------------------------------------
    // Type System Extensions
    // -------------------------------------------------------------------------

    fn print_schema_extension(&mut self, ext: &SchemaExtension) {
        self.write_str("extend schema");
        self.print_directives(&ext.directives);
        if !ext.root_operation_types.is_empty() {
            self.write_ascii(b' ');
            self.print_root_operation_types(&ext.root_operation_types);
        }
    }

    fn print_type_extension(&mut self, ext: &TypeExtension) {
        match ext {
            TypeExtension::Scalar(s) => self.print_scalar_extension(s),
            TypeExtension::Object(o) => self.print_object_extension(o),
            TypeExtension::Interface(i) => self.print_interface_extension(i),
            TypeExtension::Union(u) => self.print_union_extension(u),
            TypeExtension::Enum(e) => self.print_enum_extension(e),
            TypeExtension::InputObject(i) => self.print_input_object_extension(i),
        }
    }

    fn print_scalar_extension(&mut self, ext: &ScalarTypeExtension) {
        self.write_str("extend scalar ");
        self.write_compact(&ext.name.value);
        self.print_directives(&ext.directives);
    }

    fn print_object_extension(&mut self, ext: &ObjectTypeExtension) {
        self.out
            .write_prefixed_compact("extend type ", &ext.name.value);
        if !ext.interfaces.is_empty() {
            self.print_implements(&ext.interfaces);
        }
        if !ext.directives.is_empty() {
            self.print_directives(&ext.directives);
        }
        if !ext.fields.is_empty() {
            self.print_fields_definition(&ext.fields);
        }
    }

    fn print_interface_extension(&mut self, ext: &InterfaceTypeExtension) {
        self.write_str("extend interface ");
        self.write_compact(&ext.name.value);
        if !ext.interfaces.is_empty() {
            self.print_implements(&ext.interfaces);
        }
        if !ext.directives.is_empty() {
            self.print_directives(&ext.directives);
        }
        if !ext.fields.is_empty() {
            self.print_fields_definition(&ext.fields);
        }
    }

    fn print_union_extension(&mut self, ext: &UnionTypeExtension) {
        self.write_str("extend union ");
        self.write_compact(&ext.name.value);
        self.print_directives(&ext.directives);
        self.print_union_members(&ext.member_types);
    }

    fn print_enum_extension(&mut self, ext: &EnumTypeExtension) {
        self.write_str("extend enum ");
        self.write_compact(&ext.name.value);
        self.print_directives(&ext.directives);
        self.print_enum_values(&ext.values);
    }

    fn print_input_object_extension(&mut self, ext: &InputObjectTypeExtension) {
        self.write_str("extend input ");
        self.write_compact(&ext.name.value);
        self.print_directives(&ext.directives);
        self.print_input_fields(&ext.fields);
    }
}

impl fmt::Display for SchemaCoordinate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Type { type_name, .. } => f.write_str(&type_name.value),
            Self::Member {
                type_name,
                member_name,
                ..
            } => write!(f, "{}.{}", type_name.value, member_name.value),
            Self::Argument {
                type_name,
                member_name,
                argument_name,
                ..
            } => write!(
                f,
                "{}.{}({}:)",
                type_name.value, member_name.value, argument_name.value
            ),
            Self::Directive { directive_name, .. } => write!(f, "@{}", directive_name.value),
            Self::DirectiveArgument {
                directive_name,
                argument_name,
                ..
            } => write!(f, "@{}({}:)", directive_name.value, argument_name.value),
        }
    }
}

#[inline]
fn simple_named_type(ty: &Type) -> Option<(&CompactStr, bool)> {
    match ty {
        Type::Named(ty_name) => Some((&ty_name.value, false)),
        Type::NonNullNamed { name: ty_name, .. } => Some((&ty_name.value, true)),
        Type::List { .. } | Type::NonNullList { .. } => None,
    }
}

impl fmt::Display for Document {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printer = Printer::<_, false, true>::new(FmtSink::new(f), "  ");
        printer.print_document(self);
        printer.into_sink().finish()
    }
}

impl fmt::Display for Definition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printer = Printer::<_, false, true>::new(FmtSink::new(f), "  ");
        printer.print_definition(self);
        printer.into_sink().finish()
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printer = Printer::<_, false, true>::new(FmtSink::new(f), "  ");
        printer.print_type(self);
        printer.into_sink().finish()
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printer = Printer::<_, false, true>::new(FmtSink::new(f), "  ");
        printer.print_value(self);
        printer.into_sink().finish()
    }
}

impl fmt::Display for Directive {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printer = Printer::<_, false, true>::new(FmtSink::new(f), "  ");
        printer.write_ascii(b'@');
        printer.write_compact(&self.name.value);
        printer.print_arguments(&self.arguments);
        printer.into_sink().finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simd::{block_print_special_mask, lf_mask, quote_mask, quoted_unsafe_ascii_mask};

    #[test]
    fn printer_swar_masks_match_scalar_classification_for_all_bytes_and_lanes() {
        for fill in [0x00u8, 0x20, 0x22, 0x7E, 0x7F, 0x80, 0xFF] {
            for lane in 0..8 {
                for b in 0u8..=255 {
                    let mut arr = [fill; 8];
                    arr[lane] = b;
                    let w = u64::from_le_bytes(arr);
                    let bit = 1u64 << (lane * 8 + 7);

                    let expected_quote = b == b'"';
                    assert_eq!(
                        (quote_mask(w) & bit) != 0,
                        expected_quote,
                        "quote_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );

                    let expected_lf = b == b'\n';
                    assert_eq!(
                        (lf_mask(w) & bit) != 0,
                        expected_lf,
                        "lf_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );

                    let expected_block_special = b < 0x20 || b == b'"';
                    assert_eq!(
                        (block_print_special_mask(w) & bit) != 0,
                        expected_block_special,
                        "block_print_special_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );

                    let expected_quoted_unsafe =
                        !((0x20..0x7F).contains(&b) && b != b'"' && b != b'\\');
                    assert_eq!(
                        (quoted_unsafe_ascii_mask(w) & bit) != 0,
                        expected_quoted_unsafe,
                        "quoted_unsafe_ascii_mask mismatch for b=0x{b:02X}, lane={lane}, fill=0x{fill:02X}"
                    );
                }
            }
        }
    }

    #[test]
    fn streaming_block_string_escape_and_multiflush_utf8_roundtrip() {
        use std::fmt::Write as _;

        use crate::parse;

        // Overlapping/adjacent triple quotes, single/double quotes (non-triple),
        // leading space + trailing slash/quote, and multiline block strings.
        let cases = [
            "\"",
            "\"\"",
            "\"\"\"",
            "\"\"\"\"",
            "\"\"\"\"\"\"",
            "Say \"hello\" to \"\"world\"\"",
            "trailing quote\"",
            "trailing double\"\"",
            "  leading with \"single\" quotes",
            "  leading with trailing\"",
            "  leading with trailing\"\"",
            "  leading with \"\"\" and trailing\\",
            "  leading with \"\"\"",
            "line 1 with \"single\" and \"\"double\"\"\nline 2 with café\"",
            "first line with \"\"\" quotes\n\n  indented \"\"\"\"\"\" line\nlast line",
            "0123456789abcdef\n\"\"\"at_start\nplain_line_longer_than_eight_bytes\nend\"\"\"",
        ];
        for s in cases {
            let doc = Document {
                definitions: vec![Definition::Type(TypeDefinition::Scalar(
                    ScalarTypeDefinition {
                        description: Some(StringValue::new(s, true, crate::Span::empty(0))),
                        name: Name::new("S", crate::Span::empty(0)),
                        directives: Vec::new(),
                        span: crate::Span::empty(0),
                    },
                ))],
                span: crate::Span::empty(0),
            };
            let printed = print_document(&doc);
            let reparsed = parse(&printed).into_result().expect("valid printed SDL");
            let Definition::Type(TypeDefinition::Scalar(sc)) = &reparsed.definitions[0] else {
                panic!("expected scalar");
            };
            assert_eq!(
                sc.description.as_ref().expect("desc").value.as_str(),
                s,
                "mismatch for {s:?}, printed={printed:?}"
            );
        }

        // Document larger than STAGE_CAP (4096B) with multi-byte UTF-8 strings so
        // per-flush UTF-8 validation handles multiple flushes cleanly.
        let mut big = String::new();
        for i in 0..80 {
            let _ = write!(
                big,
                "\"\"\"\nDescription {i} with café 日本語 🚀 and \\\"\"\"quotes\\\"\"\"\n\"\"\"\nscalar S{i}\n\n"
            );
        }
        assert!(big.len() > STAGE_CAP);
        let parsed = parse(&big).into_result().expect("valid big UTF-8 SDL");
        let printed = print_document(&parsed);
        assert!(printed.len() > STAGE_CAP);
        let reparsed = parse(&printed).into_result().expect("reparsed big SDL");
        assert_eq!(parsed.definitions.len(), reparsed.definitions.len());

        // Deeply nested selection set exercising indentation past MAX_FAST_INDENT (32).
        let depth = MAX_FAST_INDENT + 6;
        let mut deep = String::new();
        for _ in 0..depth {
            deep.push_str("{ a ");
        }
        for _ in 0..depth {
            deep.push_str("} ");
        }
        let deep_doc = parse(&deep).into_result().expect("valid deep query");
        let deep_printed = print_document(&deep_doc);
        assert!(deep_printed.contains(&format!("\n{}a\n", "  ".repeat(depth))));
        let deep_reparsed = parse(&deep_printed)
            .into_result()
            .expect("reparsed deep query");
        assert_eq!(deep_doc.definitions.len(), deep_reparsed.definitions.len());
    }

    #[test]
    fn display_propagates_fmt_error_and_short_circuits_writes() {
        use std::fmt::Write as _;

        struct FailingWriter {
            remaining: usize,
            calls_after_error: usize,
            failed: bool,
        }

        impl fmt::Write for FailingWriter {
            fn write_str(&mut self, _s: &str) -> fmt::Result {
                if self.failed {
                    self.calls_after_error += 1;
                    return Err(fmt::Error);
                }
                if self.remaining == 0 {
                    self.failed = true;
                    return Err(fmt::Error);
                }
                self.remaining -= 1;
                Ok(())
            }
        }

        let doc = crate::parse(
            "type Query { user(id: ID! = \"a\\u0001\"): [User!]! @auth(role: ADMIN) }",
        )
        .into_result()
        .expect("valid SDL");
        let def = &doc.definitions[0];
        let Definition::Type(TypeDefinition::Object(obj)) = def else {
            panic!("expected object");
        };
        let field = &obj.fields[0];
        let ty = &field.ty;
        let val = field.arguments[0].default_value.as_ref().expect("default");
        let dir = &field.directives[0];

        for budget in [0usize, 1, 2, 3] {
            let mut w = FailingWriter {
                remaining: budget,
                calls_after_error: 0,
                failed: false,
            };
            assert!(write!(w, "{doc}").is_err());
            assert_eq!(w.calls_after_error, 0);

            let mut w = FailingWriter {
                remaining: budget,
                calls_after_error: 0,
                failed: false,
            };
            assert!(write!(w, "{def}").is_err());
            assert_eq!(w.calls_after_error, 0);

            let mut w = FailingWriter {
                remaining: budget,
                calls_after_error: 0,
                failed: false,
            };
            assert!(write!(w, "{ty}").is_err());
            assert_eq!(w.calls_after_error, 0);

            let mut w = FailingWriter {
                remaining: budget,
                calls_after_error: 0,
                failed: false,
            };
            assert!(write!(w, "{val}").is_err());
            assert_eq!(w.calls_after_error, 0);

            let mut w = FailingWriter {
                remaining: budget,
                calls_after_error: 0,
                failed: false,
            };
            assert!(write!(w, "{dir}").is_err());
            assert_eq!(w.calls_after_error, 0);
        }
    }
}
