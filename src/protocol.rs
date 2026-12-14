use serde_json::Value;

pub const DEFAULT_TIMEOUT_SECONDS: u64 = 30;
pub const DEFAULT_RETRY_COUNT: usize = 3;
pub const DEFAULT_RETRY_DELAY_MS: u64 = 1_000;

pub const HEADER_MCP_SESSION_ID: &str = "MCP-Session-Id";
pub const HEADER_MCP_PROTOCOL_VERSION: &str = "MCP-Protocol-Version";
pub const HEADER_LAST_EVENT_ID: &str = "Last-Event-ID";

/// Extracts `result.protocolVersion` from a JSON-RPC response (or batch) matching `expected_id`.
///
/// Requires an explicit `expected_id` so arbitrary tool results that happen to contain a
/// `protocolVersion` field can never overwrite the negotiated MCP session protocol version.
pub fn extract_protocol_version(value: &Value, expected_id: Option<&Value>) -> Option<String> {
    if let Some(values) = value.as_array() {
        for entry in values {
            if let Some(version) = extract_protocol_version(entry, expected_id) {
                return Some(version);
            }
        }
        return None;
    }

    let object = value.as_object()?;
    if let Some(expected_id) = expected_id {
        let actual_id = object.get("id")?;
        if actual_id != expected_id {
            return None;
        }
    }

    object
        .get("result")
        .and_then(Value::as_object)
        .and_then(|result| result.get("protocolVersion"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

/// Constant-time byte slice equality check for bearer tokens and authentication headers.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for index in 0..max_len {
        let lhs = *a.get(index).unwrap_or(&0);
        let rhs = *b.get(index).unwrap_or(&0);
        diff |= usize::from(lhs ^ rhs);
    }
    diff == 0
}

/// Percent-encodes a URL userinfo component (username or password) per RFC 3986.
pub fn percent_encode_userinfo(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(hex_digit(byte >> 4));
            encoded.push(hex_digit(byte & 0x0f));
        }
    }
    encoded
}

fn hex_digit(nibble: u8) -> char {
    match nibble {
        0..=9 => char::from(b'0' + nibble),
        10..=15 => char::from(b'A' + (nibble - 10)),
        _ => unreachable!(),
    }
}

/// Returns the trimmed media-type portion of a `Content-Type` header (before any `;` parameters).
pub fn content_type_media_type(header: &str) -> &str {
    header.split(';').next().unwrap_or("").trim()
}

#[cfg(test)]
mod tests {
    use crate::protocol::{constant_time_eq, content_type_media_type, percent_encode_userinfo};

    #[test]
    fn constant_time_eq_checks_equality_and_lengths() {
        assert!(constant_time_eq(b"secret-token", b"secret-token"));
        assert!(!constant_time_eq(b"secret-token", b"secret-tokeN"));
        assert!(!constant_time_eq(b"secret", b"secret-longer"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn percent_encodes_special_userinfo_characters() {
        assert_eq!(
            percent_encode_userinfo("user@host:p/w?a#b%1"),
            "user%40host%3Ap%2Fw%3Fa%23b%251"
        );
        assert_eq!(
            percent_encode_userinfo("plain_user-1.0~"),
            "plain_user-1.0~"
        );
    }

    #[test]
    fn extracts_media_type_ignoring_parameters() {
        assert!(content_type_media_type("Application/JSON; charset=utf-8")
            .eq_ignore_ascii_case("application/json"));
        assert!(content_type_media_type(" text/event-stream ")
            .eq_ignore_ascii_case("text/event-stream"));
    }
}
