use super::{Slot, client::McpError};

const MAX_MESSAGE_BYTES: usize = 256;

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
    let lead_end = tok
        .find(|c: char| !lead_trim(c))
        .unwrap_or(tok.len());
    let rest = &tok[lead_end..];
    let body_end = rest
        .rfind(|c: char| !trail_trim(c))
        .map_or(0, |i| i + rest[i..].chars().next().map_or(0, char::len_utf8));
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
            let trimmed_k = k.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-');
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

fn sanitize_message(raw: &str) -> String {
    sanitize_text(raw, MAX_MESSAGE_BYTES)
}

fn protocol(operation: &str, code: i64, message: &str) -> String {
    let detail = sanitize_message(message);
    let hint = if !detail.is_empty() {
        detail
    } else {
        match code {
            -32601 => "method or tool unavailable",
            -32602 => "invalid parameters; check the declared schema",
            -32603 => "remote internal error",
            -32600 => "invalid request",
            -32700 => "remote parse error",
            _ => "request rejected by the server",
        }
        .to_owned()
    };
    format!("{operation}: MCP protocol error ({code}): {hint}")
}

fn transport_reason(error: &McpError) -> Option<String> {
    match error {
        McpError::ResponseTooLarge(max_size) => Some(format!("response exceeds {max_size} bytes")),
        McpError::HttpStatus(status) => Some(format!("HTTP {status}")),
        McpError::SessionExpired => Some("HTTP 404; session expired".into()),
        McpError::UnexpectedContentType => Some("unexpected response content type".into()),
        McpError::AuthRequired => Some("HTTP authentication or scope required".into()),
        McpError::ConnectFailed => Some("endpoint connection failed".into()),
        McpError::TimedOut => Some("HTTP request timed out".into()),
        McpError::TransportClosedWithDetail(detail) => {
            let clean = sanitize_message(detail);
            if clean.is_empty() {
                None
            } else {
                Some(format!("transport closed; stderr: {clean}"))
            }
        }
        _ => None,
    }
}

pub(super) fn handshake(error: McpError) -> String {
    match &error {
        McpError::Protocol { code, message } => {
            let detail = sanitize_message(message);
            if detail.is_empty() {
                format!("MCP handshake protocol error ({code})")
            } else {
                format!("MCP handshake protocol error ({code}): {detail}")
            }
        }
        McpError::NoCompatibleProtocolVersion => {
            "MCP handshake failed: no common protocol version".into()
        }
        e if e.is_auth_required() => {
            "MCP handshake failed: authentication required; check credentials or sign in".into()
        }
        McpError::TransportClosed | McpError::InvalidResponse => {
            "MCP handshake failed: peer closed or returned an invalid handshake".into()
        }
        McpError::TransportClosedWithDetail(detail) => {
            let clean = sanitize_message(detail);
            if clean.is_empty() {
                "MCP handshake failed: peer closed or returned an invalid handshake".into()
            } else {
                format!("MCP handshake failed: peer closed; stderr: {clean}")
            }
        }
        other => format!(
            "MCP handshake failed: {}",
            transport_reason(other)
                .unwrap_or_else(|| "transport failed; check the endpoint and credentials".into())
        ),
    }
}

pub(super) fn request(error: McpError, slot: &Slot, operation: &str, sent: bool) -> String {
    if let McpError::Protocol { code, message } = error {
        return protocol(operation, code, &message);
    }
    if error.should_retire() {
        slot.retire();
    }
    if error.is_auth_required() {
        return format!("{operation}: authentication required; check credentials or sign in");
    }
    let reason = transport_reason(&error)
        .unwrap_or_else(|| "connection interrupted or response unreadable".into());
    let outcome = if sent {
        "; result unknown; request was not replayed"
    } else {
        ""
    };
    format!("{operation}: {reason}{outcome}")
}
