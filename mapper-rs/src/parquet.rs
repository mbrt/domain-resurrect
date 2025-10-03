//! Parquet file writing utilities

use serde::{Deserialize, Serialize};

/// Represents a relationship between two domains
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DomainPair {
    #[serde(rename = "src_dom")]
    pub source_domain: String,
    #[serde(rename = "tgt_dom")]
    pub target_domain: String,
    pub count: i32,
}

// TODO: Implement Parquet writer wrapper
// This will use the parquet and arrow crates to write DomainPair records
// to Parquet files with Snappy compression
