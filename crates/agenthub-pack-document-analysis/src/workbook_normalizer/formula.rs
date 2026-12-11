use super::{Coord, cell_address};

const MAX_ROWS: i64 = 1_048_576;
const MAX_COLUMNS: i64 = 16_384;

/// Translate the relative references of an OOXML shared formula from its anchor
/// to the cell that uses it. Quoted text and sheet names are copied verbatim.
pub(super) fn translate(formula: &str, anchor: Coord, cell: Coord) -> String {
    let (rows, columns) = (
        i64::from(cell.0) - i64::from(anchor.0),
        i64::from(cell.1) - i64::from(anchor.1),
    );
    let mut output = String::with_capacity(formula.len());
    let mut rest = formula;
    while let Some(first) = rest.chars().next() {
        let end = match first {
            '"' | '\'' => quoted_end(rest, first),
            '[' => bracket_end(rest),
            c if name_char(c) => rest.find(|c| !name_char(c)).unwrap_or(rest.len()),
            c => c.len_utf8(),
        };
        let (token, tail) = rest.split_at(end);
        let prefix = &formula[..formula.len() - rest.len()];
        rest = tail;
        let qualifier = tail.starts_with('!')
            || tail
                .strip_prefix(':')
                .is_some_and(|name| name.trim_start_matches(name_char).starts_with('!'));
        if name_char(first) && !qualifier && !tail.starts_with(['(', '[']) {
            let range = prefix.trim_end().ends_with(':') || tail.trim_start().starts_with(':');
            if let Some(reference) = shift_reference(token, rows, columns, range) {
                output.push_str(&reference);
                continue;
            }
        }
        output.push_str(token);
    }
    output
}

fn name_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '.' | '$' | '\\')
}

fn quoted_end(text: &str, quote: char) -> usize {
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((index, ch)) = chars.next() {
        if ch == quote && chars.next_if(|(_, next)| *next == quote).is_none() {
            return index + 1;
        }
    }
    text.len()
}

fn bracket_end(text: &str) -> usize {
    let mut depth = 0;
    let mut chars = text.char_indices();
    while let Some((index, ch)) = chars.next() {
        match ch {
            '[' => depth += 1,
            ']' => {
                depth -= 1;
                if depth == 0 {
                    return index + 1;
                }
            }
            '\'' => {
                chars.next();
            } // Escaped characters in structured references.
            _ => {}
        }
    }
    text.len()
}

fn shift_reference(token: &str, rows: i64, columns: i64, range: bool) -> Option<String> {
    let abs_col = token.starts_with('$');
    let name = token.strip_prefix('$').unwrap_or(token);
    let split = name
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(name.len());
    let (letters, suffix) = name.split_at(split);
    let row_only = letters.is_empty();
    let abs_row = if row_only {
        abs_col
    } else {
        suffix.starts_with('$')
    };
    let digits = suffix.strip_prefix('$').unwrap_or(suffix);
    let column_only = suffix.is_empty();
    if (row_only || column_only) && !range {
        return None;
    }
    let column = if row_only {
        1
    } else {
        if letters.len() > 3 {
            return None;
        }
        letters.bytes().fold(0, |col, letter| {
            col * 26 + i64::from(letter.to_ascii_uppercase() - b'A' + 1)
        })
    };
    let row = if column_only {
        1
    } else {
        if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        digits.parse().ok()?
    };
    if !(1..=MAX_COLUMNS).contains(&column) || !(1..=MAX_ROWS).contains(&row) {
        return None;
    }
    let column = if abs_col || row_only {
        column
    } else {
        column + columns
    };
    let row = if abs_row || column_only {
        row
    } else {
        row + rows
    };
    if !(1..=MAX_COLUMNS).contains(&column) || !(1..=MAX_ROWS).contains(&row) {
        return Some("#REF!".into());
    }
    let address = cell_address(((row - 1) as u32, (column - 1) as u32));
    let split = address.find(|c: char| c.is_ascii_digit())?;
    let (letters, digits) = address.split_at(split);
    let mut result = String::new();
    if !row_only {
        if abs_col {
            result.push('$');
        }
        result.push_str(letters);
    }
    if !column_only {
        if abs_row {
            result.push('$');
        }
        result.push_str(digits);
    }
    Some(result)
}
