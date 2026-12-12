use mygo_types::id::EntryId;
use rusqlite::Connection;

use crate::{Error, Result, vfs};

const MAX_REFERENCES: usize = 32;

#[derive(PartialEq, Eq)]
pub(super) enum Reference {
    Entry(EntryId),
    Path(String),
}

// Spaces and reserved characters in Markdown destinations may be percent-encoded.
// A '+' in a URI path is a literal plus, not a form-encoded space.
fn decode_path(path: &str) -> Option<String> {
    if !path.starts_with('/') || path.len() > 3 * 4096 {
        return None;
    }
    let mut bytes = Vec::with_capacity(path.len().min(4096));
    let mut input = path.as_bytes();
    while let Some((&first, rest)) = input.split_first() {
        if first == b'%'
            && rest.len() >= 2
            && let (Some(hi), Some(lo)) = (
                (rest[0] as char).to_digit(16),
                (rest[1] as char).to_digit(16),
            )
        {
            bytes.push((hi * 16 + lo) as u8);
            input = &rest[2..];
        } else {
            bytes.push(first);
            input = rest;
        }
        if bytes.len() > 4096 {
            return None;
        }
    }
    vfs::normalize_path(std::str::from_utf8(&bytes).ok()?).ok()
}

fn path_token(text: &str, angled: bool) -> &str {
    let mut depth = 0usize;
    for (i, c) in text.char_indices() {
        if c == '>' || c == '<' || c == '#' || c == '?' || c.is_control() {
            return &text[..i];
        }
        if angled {
            continue;
        }
        match c {
            '(' => depth += 1,
            ')' if depth > 0 => depth -= 1,
            ')' | ']' | '"' | '\'' | '`' => return &text[..i],
            c if c.is_whitespace() => return &text[..i],
            _ => (),
        }
    }
    text
}

pub(super) fn scan(text: &str) -> (Vec<Reference>, bool) {
    let mut refs = Vec::new();
    let mut consumed = 0;
    for (pos, _) in text.match_indices("://") {
        if pos < consumed {
            continue;
        }
        let before = &text[..pos];
        let (prefix, is_entry) = if let Some(prefix) = before.strip_suffix("entry") {
            (prefix, true)
        } else if let Some(prefix) = before.strip_suffix("vfs") {
            (prefix, false)
        } else {
            continue;
        };
        if prefix
            .ends_with(|c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.' | '_'))
        {
            continue;
        }
        let rest = &text[pos + 3..];
        let reference = if is_entry {
            let end = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(rest.len());
            rest[..end].parse::<EntryId>().ok().map(Reference::Entry)
        } else {
            let token = path_token(rest, prefix.ends_with('<'));
            consumed = pos + 3 + token.len();
            decode_path(token).map(Reference::Path)
        };
        if let Some(reference) = reference
            && !refs.contains(&reference)
        {
            if refs.len() == MAX_REFERENCES {
                return (refs, true);
            }
            refs.push(reference);
        }
    }
    (refs, false)
}

pub(crate) fn extract_references(conn: &Connection, text: &str) -> Result<Vec<EntryId>> {
    if text.len() > 1024 * 1024 {
        return Err(Error::bad("resource reference input exceeds 1 MiB"));
    }
    let (refs, truncated) = scan(text);
    if truncated {
        return Err(Error::bad(
            "input has more than 32 distinct resource references",
        ));
    }
    let mut ids = Vec::new();
    for reference in refs {
        let id = match reference {
            Reference::Entry(id) => Some(id),
            Reference::Path(path) => vfs::resolve_entry_id(conn, &path)?,
        };
        if let Some(id) = id
            && !ids.contains(&id)
        {
            ids.push(id);
        }
    }
    Ok(ids)
}
