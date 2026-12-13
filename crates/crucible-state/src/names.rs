//! Stack, stage and resource names as the engine makes them, and the percent-encoding that
//! carries a resource's fqn (which holds `/`) as one path segment.

/// The longest stack, stage or id segment, as `crucible-iac` allows.
pub const MAX_NAME_LEN: usize = 64;

/// The longest fqn the store accepts.
pub const MAX_FQN_LEN: usize = 512;

/// A stack or stage name: 1 to 64 ASCII letters, digits, `-` and `_`.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// A resource's fqn: names joined by `/` (`api/worker`), up to 512 bytes.
pub fn valid_fqn(fqn: &str) -> bool {
    fqn.len() <= MAX_FQN_LEN && fqn.split('/').all(valid_name)
}

const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// Percent-encode every byte but ASCII letters, digits, `-`, `_`, `.` and `~`.
pub fn encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX.get(usize::from(byte >> 4)).copied().unwrap_or(b'0')));
            out.push(char::from(HEX.get(usize::from(byte & 15)).copied().unwrap_or(b'0')));
        }
    }
    out
}

/// Decode a percent-encoded segment. `None` for a bad escape or bytes that are not UTF-8.
pub fn decode_segment(segment: &str) -> Option<String> {
    let mut out = Vec::with_capacity(segment.len());
    let mut bytes = segment.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let high = hex_value(bytes.next()?)?;
            let low = hex_value(bytes.next()?)?;
            out.push(high << 4 | low);
        } else {
            out.push(byte);
        }
    }
    String::from_utf8(out).ok()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segments_round_trip() {
        for s in ["web", "api/worker", "a b%c", "é/ü", ""] {
            assert_eq!(decode_segment(&encode_segment(s)).as_deref(), Some(s));
        }
        assert_eq!(encode_segment("api/worker"), "api%2Fworker");
        assert_eq!(decode_segment("bad%z1"), None);
        assert_eq!(decode_segment("cut%2"), None);
        assert_eq!(decode_segment("%FF"), None);
    }

    #[test]
    fn names_follow_the_engine() {
        assert!(valid_name("bank") && valid_name("m9_a-1"));
        assert!(!valid_name("") && !valid_name("a b") && !valid_name(&"x".repeat(65)));
        assert!(valid_fqn("web") && valid_fqn("api/worker"));
        assert!(!valid_fqn("") && !valid_fqn("/web") && !valid_fqn(".outputs"));
    }
}
