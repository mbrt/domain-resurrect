//! Domain extraction and eTLD+1 logic

use anyhow::Result;
use url::Url;

/// Extract the effective top-level domain plus one (eTLD+1) from a URL
///
/// Returns None if the URL is invalid or doesn't have a valid eTLD+1
pub fn etld1(raw_url: &str) -> Option<String> {
    if raw_url.is_empty() {
        return None;
    }

    let raw_url = raw_url.trim();

    // Parse the URL to extract the hostname
    // Handle protocol-relative URLs by prepending a scheme
    let url_to_parse = if raw_url.starts_with("//") {
        format!("http:{}", raw_url)
    } else {
        raw_url.to_string()
    };

    let parsed_url = Url::parse(&url_to_parse).ok()?;
    let hostname = parsed_url.host_str()?;

    // Get the effective TLD plus one
    etld_plus_one(hostname).ok()
}

/// Returns the effective top-level domain plus one for a given domain
///
/// This is adapted from the Go implementation to ignore non-public suffixes
fn etld_plus_one(domain: &str) -> Result<String> {
    // Check for invalid domain patterns
    if domain.starts_with('.') || domain.ends_with('.') || domain.contains("..") {
        anyhow::bail!("empty label in domain {:?}", domain);
    }

    // Use psl crate to get the registrable domain (eTLD+1)
    let domain_obj = psl::domain(domain.as_bytes())
        .ok_or_else(|| anyhow::anyhow!("cannot derive eTLD+1 for domain {:?}", domain))?;

    // Check if it's a known public suffix (ICANN)
    let suffix = domain_obj.suffix();
    if !suffix.is_known() {
        anyhow::bail!("non-ICANN domain {:?}", domain);
    }

    // Get the registrable domain as a string
    let etld_plus_one = std::str::from_utf8(domain_obj.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid UTF-8 in domain"))?;

    // Validate UTF-8
    if !etld_plus_one.is_ascii()
        && !etld_plus_one
            .chars()
            .all(|c| c.is_alphanumeric() || c == '.' || c == '-')
    {
        anyhow::bail!("invalid characters in domain {:?}", etld_plus_one);
    }

    Ok(etld_plus_one.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_etld1() {
        let tests = vec![
            ("http://example.com", Some("example.com")),
            ("https://sub.example.com", Some("example.com")),
            ("//example.com", Some("example.com")),
            ("ftp://example.com", Some("example.com")),
            ("https://foo.com/link.html#section", Some("foo.com")),
            ("https://foo.com?query=param", Some("foo.com")),
            ("https://foo.co.uk", Some("foo.co.uk")),
            ("https://sub.foo.co.uk", Some("foo.co.uk")),
            ("https://example.blogspot.com", Some("example.blogspot.com")),
            (
                "https://sub.example.blogspot.com",
                Some("example.blogspot.com"),
            ),
            ("http://localhost", None),
            ("http://127.0.0.1", None),
            ("", None),
            ("  Http://example.com", Some("example.com")),
        ];

        for (url, expected) in tests {
            let result = etld1(url);
            assert_eq!(
                result.as_deref(),
                expected,
                "etld1({:?}) = {:?}; want {:?}",
                url,
                result,
                expected
            );
        }
    }
}
