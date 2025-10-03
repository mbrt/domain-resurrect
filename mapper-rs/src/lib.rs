//! Mapper library for processing Common Crawl WAT files
//!
//! This library provides functionality to extract domain relationships from
//! Common Crawl WAT files and write them to Parquet format.

pub mod domain;
pub mod mapper;
pub mod parquet;
pub mod reader;
pub mod stats;

// Re-export key types
pub use mapper::map_phase;
pub use reader::{new_path_reader, PathReader};
pub use stats::Counts;
