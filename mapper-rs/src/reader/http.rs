//! HTTP/HTTPS reader

use super::PathReader;
use anyhow::Result;
use std::io::Read;

/// Reader for HTTP/HTTPS resources
pub struct HttpPathReader {
    base_url: String,
}

impl HttpPathReader {
    pub fn new(prefix: &str) -> Self {
        let base_url = prefix.trim_end_matches('/').to_string() + "/";
        Self { base_url }
    }
}

impl PathReader for HttpPathReader {
    fn open_path(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let url = format!("{}{}", self.base_url, path);
        let response = ureq::get(&url).call()?;

        if response.status() != 200 {
            anyhow::bail!("failed to get {:?}: status {}", path, response.status());
        }

        Ok(Box::new(response.into_reader()))
    }
}
