//! Local filesystem reader

use super::PathReader;
use anyhow::Result;
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;

/// Reader for local filesystem
pub struct LocalFSPathReader {
    root: PathBuf,
}

impl LocalFSPathReader {
    pub fn new(prefix: &str) -> Self {
        let root = prefix.trim_start_matches("file://");
        Self {
            root: PathBuf::from(root),
        }
    }
}

impl PathReader for LocalFSPathReader {
    fn open_path(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let full_path = self.root.join(path);
        let file = File::open(full_path)?;
        Ok(Box::new(file))
    }
}
