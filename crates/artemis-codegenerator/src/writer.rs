//! A small indentation-aware writer for the generated source, with the
//! few layout rules the generator needs (doc comments, signatures that
//! wrap like rustfmt's at 100 columns).

use std::fmt::{self, Write as _};

/// The line width generated code wraps at (rustfmt's default).
const MAX_WIDTH: usize = 100;
const INDENT: &str = "    ";
/// 32 spaces (8 indent levels) for single-slice indent copies.
const SPACES: &str = "                                ";

#[derive(Debug, Default)]
pub(crate) struct Code {
    out: String,
    depth: usize,
}

impl Code {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            out: String::with_capacity(capacity),
            depth: 0,
        }
    }

    /// The text written. Every `open`/`indent` was closed.
    pub(crate) fn finish(self) -> String {
        debug_assert_eq!(self.depth, 0, "unbalanced open/close in the emitter");
        self.out
    }

    fn leave(&mut self) {
        self.depth = self
            .depth
            .checked_sub(1)
            .expect("the emitter closed a block it did not open");
    }

    /// Width available on the current line.
    #[inline]
    pub(crate) fn width(&self) -> usize {
        MAX_WIDTH.saturating_sub(self.depth * INDENT.len())
    }

    #[inline]
    fn push_indent(&mut self) {
        let n = self.depth * INDENT.len();
        if n <= SPACES.len() {
            self.out.push_str(&SPACES[..n]);
        } else {
            for _ in 0..self.depth {
                self.out.push_str(INDENT);
            }
        }
    }

    /// Start a line by writing the current indentation.
    #[inline]
    pub(crate) fn begin_line(&mut self) {
        self.push_indent();
    }

    /// Append a string slice to the current line.
    #[inline]
    pub(crate) fn push(&mut self, text: &str) {
        self.out.push_str(text);
    }

    /// Append a single character to the current line.
    #[inline]
    pub(crate) fn push_char(&mut self, ch: char) {
        self.out.push(ch);
    }

    /// Append formatted arguments to the current line.
    #[inline]
    pub(crate) fn push_fmt(&mut self, args: fmt::Arguments<'_>) {
        let _ = self.out.write_fmt(args);
    }

    /// Append a Rust string literal for `s`, fast-pathing plain ASCII strings
    /// that need no escaping (such as GraphQL identifiers).
    #[inline]
    pub(crate) fn push_lit(&mut self, s: &str) {
        if is_plain_ascii_lit(s) {
            self.out.push('"');
            self.out.push_str(s);
            self.out.push('"');
        } else {
            let _ = write!(self.out, "{s:?}");
        }
    }

    /// Append a Rust raw string literal for `text` with the fewest `#`s that
    /// delimit it (none unless it contains `"`), writing directly into the
    /// output buffer without an intermediate allocation.
    pub(crate) fn push_raw_str(&mut self, text: &str) {
        let hashes = raw_hashes(text);
        self.out.push('r');
        for _ in 0..hashes {
            self.out.push('#');
        }
        self.out.push('"');
        self.out.push_str(text);
        self.out.push('"');
        for _ in 0..hashes {
            self.out.push('#');
        }
    }

    /// Terminate the current line with `\n`.
    #[inline]
    pub(crate) fn end_line(&mut self) {
        self.out.push('\n');
    }

    /// Terminate the current line with `\n` and indent subsequent lines.
    #[inline]
    pub(crate) fn end_open(&mut self) {
        self.out.push('\n');
        self.depth += 1;
    }

    #[inline]
    pub(crate) fn line(&mut self, text: &str) {
        if text.is_empty() {
            self.out.push('\n');
            return;
        }
        self.push_indent();
        self.out.push_str(text);
        self.out.push('\n');
    }

    /// Write a formatted line directly into the output buffer without an
    /// intermediate `String` allocation.
    #[inline]
    pub(crate) fn line_fmt(&mut self, args: fmt::Arguments<'_>) {
        self.push_indent();
        let _ = self.out.write_fmt(args);
        self.out.push('\n');
    }

    /// A line ending in an opening brace; indents what follows.
    #[inline]
    pub(crate) fn open(&mut self, text: &str) {
        self.line(text);
        self.depth += 1;
    }

    /// A formatted line ending in an opening brace; indents what follows.
    #[inline]
    pub(crate) fn open_fmt(&mut self, args: fmt::Arguments<'_>) {
        self.line_fmt(args);
        self.depth += 1;
    }

    /// Dedent, then a closing line.
    #[inline]
    pub(crate) fn close(&mut self, text: &str) {
        self.leave();
        self.line(text);
    }

    /// One empty line, never two in a row and never right after an
    /// opening brace.
    #[inline]
    pub(crate) fn blank(&mut self) {
        if !(self.out.is_empty() || self.out.ends_with("\n\n") || self.out.ends_with("{\n")) {
            self.out.push('\n');
        }
    }

    /// Emit `///` doc comment lines for one paragraph. Returns `true` if the
    /// paragraph was non-empty and emitted at least one line.
    pub(crate) fn doc_paragraph(&mut self, paragraph: &str) -> bool {
        let paragraph = paragraph.trim_end();
        if paragraph.trim().is_empty() {
            return false;
        }
        let mut in_fence = false;
        for line in paragraph.lines() {
            let line = line.trim_end();
            let trimmed = line.trim_start();
            let line = if trimmed.starts_with("```") {
                let opening = !in_fence;
                in_fence = !in_fence;
                if opening && trimmed.trim_start_matches('`').trim().is_empty() {
                    "```text"
                } else {
                    line
                }
            } else {
                line
            };
            if line.is_empty() {
                self.line("///");
            } else {
                self.push_indent();
                self.out.push_str("/// ");
                self.out.push_str(line);
                self.out.push('\n');
            }
        }
        if in_fence {
            self.line("/// ```");
        }
        true
    }

    /// Does `text` fit on a line at the current depth?
    #[inline]
    pub(crate) fn fits(&self, text: &str) -> bool {
        text.len() <= self.width()
    }

    /// Does a line of `len` bytes fit at the current depth?
    #[inline]
    pub(crate) fn fits_len(&self, len: usize) -> bool {
        len <= self.width()
    }

    #[inline]
    pub(crate) fn indent(&mut self) {
        self.depth += 1;
    }

    #[inline]
    pub(crate) fn dedent(&mut self) {
        self.leave();
    }
}

/// True when `s` formats as `"<s verbatim>"` under `fmt::Debug`.
#[inline]
pub(crate) fn is_plain_ascii_lit(s: &str) -> bool {
    s.bytes()
        .all(|b| (0x20..=0x7e).contains(&b) && b != b'"' && b != b'\\')
}

/// Byte length of `format!("{s:?}")`, without allocating for plain ASCII.
#[inline]
pub(crate) fn lit_len(s: &str) -> usize {
    if is_plain_ascii_lit(s) {
        s.len() + 2
    } else {
        struct Len(usize);
        impl fmt::Write for Len {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.0 += s.len();
                Ok(())
            }
        }
        let mut l = Len(0);
        let _ = write!(l, "{s:?}");
        l.0
    }
}

/// Fewest `#`s needed to delimit a Rust raw string literal containing `text`.
pub(crate) fn raw_hashes(mut text: &str) -> usize {
    let mut max_after_quote: Option<usize> = None;
    while let Some(pos) = text.find('"') {
        text = &text[pos + 1..];
        let run = text.bytes().take_while(|&b| b == b'#').count();
        max_after_quote = Some(max_after_quote.map_or(run, |m| m.max(run)));
        text = &text[run..];
    }
    match max_after_quote {
        None => 0,
        Some(max) => max + 1,
    }
}

/// A Rust string literal formatter for `s` (zero intermediate allocation).
pub(crate) struct Lit<'a>(pub(crate) &'a str);

impl fmt::Display for Lit<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if is_plain_ascii_lit(self.0) {
            f.write_str("\"")?;
            f.write_str(self.0)?;
            f.write_str("\"")
        } else {
            fmt::Debug::fmt(self.0, f)
        }
    }
}
