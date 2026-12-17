use super::{Slot, client::McpError};
use mygo_base::redact::sanitize_text;

const MAX_MESSAGE_BYTES: usize = 256;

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

pub(super) fn transport_reason(error: &McpError) -> Option<String> {
    match error {
        McpError::ResponseTooLarge(max_size) => Some(format!("response exceeds {max_size} bytes")),
        McpError::HttpStatus(status) => Some(format!("HTTP {status}")),
        McpError::SessionExpired => Some("HTTP 404; session expired".into()),
        McpError::UnexpectedContentType => Some("unexpected response content type".into()),
        McpError::RefresherOffline(name) => Some(format!(
            "OAuth refresher {} offline; wait for it to reconnect or sign in on this node to take over",
            sanitize_message(name)
        )),
        McpError::RefreshRetry => Some("OAuth refresh unavailable; retry later".into()),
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
