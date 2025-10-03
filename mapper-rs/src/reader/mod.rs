//! File reading abstraction for various protocols

use anyhow::Result;
use std::io::Read;

pub mod http;
pub mod local;
pub mod s3;
pub mod stats;

pub use stats::ReaderStatsTracker;

/// Trait for reading files from various sources
pub trait PathReader: Send {
    /// Open a file at the specified path
    fn open_path(&self, path: &str) -> Result<Box<dyn Read + Send>>;
}

/// Create a new PathReader based on the prefix
pub fn new_path_reader(prefix: &str) -> Result<Box<dyn PathReader>> {
    if prefix.starts_with("s3://") {
        s3::S3PathReader::new(prefix)
    } else if prefix.starts_with("http://")
        || prefix.starts_with("https://")
        || prefix.starts_with("//")
    {
        Ok(Box::new(http::HttpPathReader::new(prefix)))
    } else if prefix.starts_with("file://") || !prefix.contains("://") {
        Ok(Box::new(local::LocalFSPathReader::new(prefix)))
    } else {
        anyhow::bail!("unsupported prefix: {:?}", prefix)
    }
}

/// Split a URI into prefix and path components
pub fn split_uri(uri: &str) -> (String, String) {
    if let Ok(parsed) = url::Url::parse(uri) {
        if !parsed.scheme().is_empty() {
            let host = parsed.host_str().unwrap_or("");
            let host_with_port = if let Some(port) = parsed.port() {
                format!("{}:{}", host, port)
            } else {
                host.to_string()
            };
            let prefix = format!("{}://{}", parsed.scheme(), host_with_port);
            let path = parsed.path().trim_start_matches('/').to_string();
            return (prefix, path);
        }
    }
    (String::new(), uri.to_string())
}

/// Open a URI using the appropriate PathReader
pub fn open_uri(uri: &str) -> Result<Box<dyn Read + Send>> {
    let (prefix, path) = split_uri(uri);
    let reader = new_path_reader(&prefix)?;
    reader.open_path(&path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_uri() {
        let tests = vec![
            (
                "s3://my-bucket/dir/foo.txt",
                "s3://my-bucket",
                "dir/foo.txt",
            ),
            (
                "http://localhost:8080/path.wat.gz",
                "http://localhost:8080",
                "path.wat.gz",
            ),
            (
                "file:///testdata/warc.wat.gz",
                "file://",
                "testdata/warc.wat.gz",
            ),
            ("testdata/warc.wat.gz", "", "testdata/warc.wat.gz"),
            ("/tmp/warc.wat.gz", "", "/tmp/warc.wat.gz"),
        ];

        for (uri, expected_prefix, expected_path) in tests {
            let (prefix, path) = split_uri(uri);
            assert_eq!(prefix, expected_prefix, "prefix mismatch for {}", uri);
            assert_eq!(path, expected_path, "path mismatch for {}", uri);
        }
    }
}
