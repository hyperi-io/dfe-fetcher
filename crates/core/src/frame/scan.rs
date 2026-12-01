// Project:   dfe-fetcher
// File:      crates/core/src/frame/scan.rs
// Purpose:   Line ends and the whitespace trimmed around a framed row
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Where a line ends, and the whitespace a row loses once framed: a line's
//! `\r\n` and the blanks around it, or the whitespace around a page.

/// Where the next line ends in `bytes`: the newline's offset, if one is present.
#[must_use]
pub fn next_newline(bytes: &[u8]) -> Option<usize> {
    memchr::memchr(b'\n', bytes)
}

/// The `start..end` of `line` once surrounding whitespace (including the
/// `\r\n` or `\n` terminator) is dropped; empty when the line is blank.
#[must_use]
pub fn trim_range(line: &[u8]) -> (usize, usize) {
    let mut end = line.len();
    while end > 0 && line[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    let mut start = 0;
    while start < end && line[start].is_ascii_whitespace() {
        start += 1;
    }
    (start, end)
}

/// A line without its terminator and surrounding whitespace.
#[must_use]
pub fn trim_line(line: &[u8]) -> &[u8] {
    let (start, end) = trim_range(line);
    &line[start..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_lines_of_cr_and_blank_space() {
        assert_eq!(trim_line(b"{\"a\":1}\r"), b"{\"a\":1}");
        assert_eq!(trim_line(b"  \r"), b"");
        assert_eq!(trim_range(b" ab \n"), (1, 3));
        assert_eq!(next_newline(b"ab\ncd"), Some(2));
        assert_eq!(next_newline(b"abcd"), None);
    }
}
