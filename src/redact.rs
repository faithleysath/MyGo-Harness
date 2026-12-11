fn is_secret_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    matches!(
        k.as_str(),
        "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "token"
            | "access_token"
            | "refresh_token"
            | "api_key"
            | "apikey"
            | "x-api-key"
            | "secret"
            | "client_secret"
            | "password"
            | "passwd"
            | "credential"
            | "key"
    ) || k.ends_with("_token")
        || k.ends_with("_secret")
        || k.ends_with("_key")
}

pub(crate) fn sanitize_url(url: &reqwest::Url) -> String {
    let mut clean = url.clone();
    let had_query = clean.query().is_some();
    let _ = clean.set_username("");
    let _ = clean.set_password(None);
    clean.set_query(None);
    clean.set_fragment(None);
    let mut out = String::from(clean);
    if had_query {
        out.push_str("?[redacted]");
    }
    out
}

fn sanitize_embedded_url(tok: &str) -> Option<String> {
    let lead_trim = |c: char| matches!(c, '(' | '[' | '{' | '"' | '\'' | '<');
    let trail_trim = |c: char| matches!(c, ')' | ']' | '}' | '"' | '\'' | '>' | ',' | ';' | ':');
    let lead_end = tok.find(|c: char| !lead_trim(c)).unwrap_or(tok.len());
    let rest = &tok[lead_end..];
    let body_end = rest.rfind(|c: char| !trail_trim(c)).map_or(0, |i| {
        i + rest[i..].chars().next().map_or(0, char::len_utf8)
    });
    let core = &rest[..body_end];
    let lower = core.to_ascii_lowercase();
    if !lower.starts_with("http://") && !lower.starts_with("https://") {
        return None;
    }
    let prefix = &tok[..lead_end];
    let suffix = &rest[body_end..];
    let replacement = if let Ok(mut url) = reqwest::Url::parse(core) {
        let had_secret =
            !url.username().is_empty() || url.password().is_some() || url.query().is_some();
        let _ = url.set_username("");
        let _ = url.set_password(None);
        url.set_query(None);
        url.set_fragment(None);
        if had_secret {
            format!("{}?[redacted]", url.as_str())
        } else {
            String::from(url)
        }
    } else {
        "[redacted-url]".to_owned()
    };
    Some(format!("{prefix}{replacement}{suffix}"))
}

// Strip control characters, redact URL credentials/queries and auth tokens, and bound length.
pub(crate) fn sanitize_text(raw: &str, max_bytes: usize) -> String {
    let mut clean = String::with_capacity(raw.len().min(max_bytes));
    let mut prev_ws = true;
    for ch in raw.chars() {
        if ch.is_control() {
            if matches!(ch, '\n' | '\r' | '\t') && !prev_ws {
                clean.push(' ');
                prev_ws = true;
            }
        } else if ch.is_whitespace() {
            if !prev_ws {
                clean.push(' ');
                prev_ws = true;
            }
        } else {
            clean.push(ch);
            prev_ws = false;
        }
    }
    let clean = clean.trim();
    if clean.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(clean.len().min(max_bytes));
    let mut redact_next = false;
    for (i, tok) in clean.split(' ').enumerate() {
        if i > 0 {
            out.push(' ');
        }
        if redact_next {
            out.push_str("[redacted]");
            redact_next = false;
            continue;
        }
        let lower = tok.to_ascii_lowercase();
        if matches!(lower.as_str(), "bearer" | "basic" | "dpop") {
            out.push_str(tok);
            redact_next = true;
            continue;
        }
        if let Some(redacted_url) = sanitize_embedded_url(tok) {
            out.push_str(&redacted_url);
            if out.len() > max_bytes {
                break;
            }
            continue;
        }
        if let Some((k, _)) = tok.split_once(['=', ':']) {
            let trimmed_k =
                k.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-');
            if is_secret_key(trimmed_k) {
                let sep = &tok[k.len()..k.len() + 1];
                out.push_str(k);
                out.push_str(sep);
                out.push_str("[redacted]");
                if tok.len() == k.len() + 1 {
                    redact_next = true;
                }
                continue;
            }
        }
        out.push_str(tok);
        if out.len() > max_bytes {
            break;
        }
    }
    if out.len() > max_bytes {
        let cut = out.floor_char_boundary(max_bytes);
        out.truncate(cut);
        out.push('…');
    }
    out
}
