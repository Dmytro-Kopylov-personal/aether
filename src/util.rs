//! Small utilities shared across the crate.

/// Constant-time byte comparison for sensitive values (API keys, tokens).
///
/// Prevents timing side-channel attacks by always scanning the full
/// length of both slices regardless of where a mismatch occurs.
#[inline]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut acc: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        acc |= x ^ y;
    }
    acc == 0
}

/// Strip characters that are unsafe in a Content-Disposition filename.
///
/// Removes CR, LF, double quotes, backslashes, and control characters.
pub fn sanitize_filename_component(s: &str) -> String {
    s.chars()
        .filter(|c| !matches!(c, '\r' | '\n' | '"' | '\\') && !c.is_control())
        .collect()
}

/// Redact userinfo (user:password@) from a URL string before logging.
pub fn redact_url_credentials(url: &str) -> String {
    // Strip protocol prefix to find userinfo
    if let Some(rest) = url.strip_prefix("http://") {
        if let Some(at_pos) = rest.find('@') {
            return format!("http://***:****@{}", &rest[at_pos + 1..]);
        }
    } else if let Some(rest) = url.strip_prefix("https://") {
        if let Some(at_pos) = rest.find('@') {
            return format!("https://***:****@{}", &rest[at_pos + 1..]);
        }
    }
    url.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_constant_time_eq_match() {
        assert!(constant_time_eq(b"secret", b"secret"));
    }

    #[test]
    fn test_constant_time_eq_mismatch() {
        assert!(!constant_time_eq(b"secret", b"wrong!"));
    }

    #[test]
    fn test_constant_time_eq_different_lengths() {
        assert!(!constant_time_eq(b"short", b"longer_string"));
    }

    #[test]
    fn test_constant_time_eq_empty() {
        assert!(constant_time_eq(b"", b""));
    }
}
