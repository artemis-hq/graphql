//! Source spans and 1-based line/column locations.

use std::fmt;
use std::ops::Range;

use crate::simd::scan_until_line_terminator;

/// A half-open byte range `[start, end)` within a GraphQL source document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Span {
    /// Inclusive start byte offset.
    pub start: u32,
    /// Exclusive end byte offset.
    pub end: u32,
}

impl Span {
    /// Create a new span from byte offsets.
    #[inline]
    pub const fn new(start: u32, end: u32) -> Self {
        Self { start, end }
    }

    /// Create a span from `usize` byte offsets, saturating at `u32::MAX`.
    #[inline]
    pub fn from_usize(start: usize, end: usize) -> Self {
        Self {
            start: u32::try_from(start).unwrap_or(u32::MAX),
            end: u32::try_from(end).unwrap_or(u32::MAX),
        }
    }

    /// Create a zero-length span at `offset`.
    #[inline]
    pub const fn empty(offset: u32) -> Self {
        Self {
            start: offset,
            end: offset,
        }
    }

    /// Merge two spans into the smallest span covering both.
    #[inline]
    pub const fn merge(self, other: Self) -> Self {
        let start = if self.start < other.start {
            self.start
        } else {
            other.start
        };
        let end = if self.end > other.end {
            self.end
        } else {
            other.end
        };
        Self { start, end }
    }

    /// Return the start byte offset as `usize`.
    #[inline]
    pub const fn start_usize(self) -> usize {
        self.start as usize
    }

    /// Return the end byte offset as `usize`.
    #[inline]
    pub const fn end_usize(self) -> usize {
        self.end as usize
    }

    /// Return the byte length of this span.
    #[inline]
    pub const fn len(self) -> usize {
        self.end.saturating_sub(self.start) as usize
    }

    /// Return `true` if this span covers zero bytes.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.start >= self.end
    }

    /// Convert this span into a `Range<usize>` suitable for slicing `&str`.
    #[inline]
    pub const fn to_range(self) -> Range<usize> {
        self.start as usize..self.end as usize
    }

    /// Slice `source` using this span, returning `None` if out of bounds or not
    /// on UTF-8 boundaries.
    #[inline]
    pub fn slice(self, source: &str) -> Option<&str> {
        source.get(self.to_range())
    }
}

impl From<Span> for Range<usize> {
    #[inline]
    fn from(span: Span) -> Self {
        span.to_range()
    }
}

/// A 1-based line and column location in a GraphQL source document.
///
/// Follows the GraphQL specification `SourceLocation` convention: both `line`
/// and `column` start at `1`, `\r\n` counts as a single line terminator, and
/// `column` counts Unicode scalar values (`char`s) from the start of the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SourceLocation {
    /// 1-based line number.
    pub line: usize,
    /// 1-based column number (in Unicode scalar values).
    pub column: usize,
}

impl SourceLocation {
    /// Create a new 1-based source location.
    #[inline]
    pub const fn new(line: usize, column: usize) -> Self {
        Self { line, column }
    }

    /// Compute the 1-based [`SourceLocation`] of `byte_offset` within `source`.
    ///
    /// If `byte_offset` is past the end of `source`, it is clamped to
    /// `source.len()`. If `byte_offset` lands inside a multi-byte UTF-8
    /// sequence, it backs up to the start of that character.
    pub fn from_offset(source: &str, byte_offset: usize) -> Self {
        Self::from_offset_since(source, byte_offset, 1, 0).0
    }

    /// Compute the 1-based [`SourceLocation`] for the start of `span` within
    /// `source`.
    #[inline]
    pub fn from_span(source: &str, span: Span) -> Self {
        Self::from_offset(source, span.start_usize())
    }

    /// Compute the 1-based [`SourceLocation`] of `byte_offset` starting from a known
    /// line boundary `(start_line, start_line_offset)` at or before `byte_offset`,
    /// returning `(location, line_start_offset)` so subsequent errors in source
    /// order can resume without rescanning from byte 0.
    pub(crate) fn from_offset_since(
        source: &str,
        byte_offset: usize,
        start_line: usize,
        start_line_offset: usize,
    ) -> (Self, usize) {
        let mut target = byte_offset.min(source.len());
        while target > 0 && !source.is_char_boundary(target) {
            target -= 1;
        }

        let bytes = source.as_bytes();
        let prefix = &bytes[..target];
        let (mut line, mut line_start, mut i) = if target >= start_line_offset {
            (start_line, start_line_offset, start_line_offset)
        } else {
            (1usize, 0usize, 0usize)
        };

        while i < target {
            i = scan_until_line_terminator(prefix, i);
            if i >= target {
                break;
            }
            match bytes[i] {
                b'\n' => {
                    line += 1;
                    i += 1;
                    line_start = i;
                }
                b'\r' => {
                    line += 1;
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\n' {
                        if i < target {
                            i += 1;
                        } else {
                            // Offset pointed between `\r` and `\n`; report end of current line.
                            line -= 1;
                            break;
                        }
                    }
                    line_start = i;
                }
                _ => i += 1,
            }
        }

        let line_slice = &source[line_start..target];
        let column = if line_slice.is_ascii() {
            line_slice.len() + 1
        } else {
            line_slice.chars().count() + 1
        };
        (Self { line, column }, line_start)
    }
}

impl fmt::Display for SourceLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.line, self.column)
    }
}

/// Incremental line-boundary cursor shared by the lexer and parser so repeated
/// [`SourceLocation`] lookups in source order resume from the previous line
/// instead of rescanning from byte 0.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LineCursor {
    line: usize,
    line_start: usize,
}

impl LineCursor {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            line: 1,
            line_start: 0,
        }
    }

    /// Compute the 1-based [`SourceLocation`] of `byte_offset` within `source`,
    /// updating the cursor to that line's start boundary.
    #[inline]
    pub(crate) fn location(&mut self, source: &str, byte_offset: usize) -> SourceLocation {
        let (loc, line_start) =
            SourceLocation::from_offset_since(source, byte_offset, self.line, self.line_start);
        self.line = loc.line;
        self.line_start = line_start;
        loc
    }
}

#[cfg(test)]
mod tests {
    use super::SourceLocation;

    fn naive_location(source: &str, byte_offset: usize) -> SourceLocation {
        let mut target = byte_offset.min(source.len());
        while target > 0 && !source.is_char_boundary(target) {
            target -= 1;
        }
        let bytes = source.as_bytes();
        let mut line = 1usize;
        let mut line_start = 0usize;
        let mut i = 0usize;
        while i < target {
            match bytes[i] {
                b'\n' => {
                    line += 1;
                    i += 1;
                    line_start = i;
                }
                b'\r' => {
                    line += 1;
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\n' {
                        if i < target {
                            i += 1;
                        } else {
                            line -= 1;
                            break;
                        }
                    }
                    line_start = i;
                }
                _ => i += 1,
            }
        }
        let column = source[line_start..target].chars().count() + 1;
        SourceLocation::new(line, column)
    }

    #[test]
    fn from_offset_since_matches_scalar_across_swar_boundaries() {
        // Includes CRLF straddling the 8-byte boundary (offset 7..9), bare CR,
        // LF, long ASCII lines, and multi-byte UTF-8 characters.
        let src = "1234567\r\nabcdefghij\nline3\rline4_café_🚀\r\nend";
        let mut last_line = 1usize;
        let mut last_line_start = 0usize;
        for offset in 0..=src.len() + 2 {
            let expected = naive_location(src, offset);
            assert_eq!(
                SourceLocation::from_offset(src, offset),
                expected,
                "from_offset mismatch at {offset}"
            );
            let (inc, new_start) =
                SourceLocation::from_offset_since(src, offset, last_line, last_line_start);
            assert_eq!(inc, expected, "incremental mismatch at {offset}");
            last_line = inc.line;
            last_line_start = new_start;
        }
        // Jumping backwards resets cleanly to line 1.
        let (back, start) = SourceLocation::from_offset_since(src, 3, last_line, last_line_start);
        assert_eq!(back, SourceLocation::new(1, 4));
        assert_eq!(start, 0);
    }

    #[test]
    fn from_offset_since_matches_scalar_across_32_byte_simd_boundaries() {
        // CRLF straddling the 32-byte boundary (offset 31..33), long line (>64B)
        // with LF and bare CR, and multi-byte UTF-8.
        let mut src = String::new();
        src.push_str(&"a".repeat(31));
        src.push_str("\r\n");
        src.push_str(&"b".repeat(64));
        src.push('\n');
        src.push_str(&"c".repeat(33));
        src.push('\r');
        src.push_str("line_café_🚀\r\ntail");

        let mut last_line = 1usize;
        let mut last_line_start = 0usize;
        for offset in 0..=src.len() + 2 {
            let expected = naive_location(&src, offset);
            assert_eq!(
                SourceLocation::from_offset(&src, offset),
                expected,
                "from_offset mismatch at {offset}"
            );
            let (inc, new_start) =
                SourceLocation::from_offset_since(&src, offset, last_line, last_line_start);
            assert_eq!(inc, expected, "incremental mismatch at {offset}");
            last_line = inc.line;
            last_line_start = new_start;
        }
    }

    #[test]
    fn line_terminators_at_every_simd_lane_match_scalar() {
        // Slide each terminator across the 32- and 64-byte chunk edges, so
        // `\r\n` is split at every one of them, and check every offset,
        // including the one between `\r` and `\n`.
        for terminator in ["\n", "\r", "\r\n", "\n\r", "\r\r\n"] {
            for lead in 0..=100 {
                let src = format!("{}{terminator}{}", "a".repeat(lead), "b".repeat(70));
                for offset in 0..=src.len() {
                    assert_eq!(
                        SourceLocation::from_offset(&src, offset),
                        naive_location(&src, offset),
                        "mismatch for {terminator:?} after {lead} bytes at {offset}"
                    );
                }
            }
        }
    }
}
