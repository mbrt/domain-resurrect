//! MapperWorker implementation

use crate::parquet::DomainPair;
use crate::reader::PathReader;
use crate::stats::Counts;
use anyhow::Result;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::Instant;

use super::record::process_wat_record;

/// Worker that processes WAT files and writes to Parquet
pub struct MapperWorker {
    path_reader: Box<dyn PathReader>,
    flush_every: usize,
    batch: Vec<DomainPair>,
    // TODO: Add Parquet writer
}

impl MapperWorker {
    pub fn new(
        path_reader: Box<dyn PathReader>,
        _out_path: &Path,
        flush_every: usize,
    ) -> Result<Self> {
        // TODO: Create Parquet writer
        Ok(Self {
            path_reader,
            flush_every,
            batch: Vec::new(),
        })
    }

    /// Process a WAT file and return statistics
    pub fn ingest(&mut self, wat_path: &str) -> Result<Counts> {
        let mut stats = Counts::default();
        let start = Instant::now();

        // Open WAT file
        let reader = self.path_reader.open_path(wat_path)?;

        // TODO: Track read statistics
        // TODO: Handle gzip decompression
        let buf_reader = BufReader::new(reader);

        // Process line by line
        for line in buf_reader.lines() {
            let line = line?;

            if line.is_empty() || !line.starts_with('{') {
                continue;
            }

            stats.pages += 1;

            match process_wat_record(line.as_bytes()) {
                Ok(parsed) => {
                    for (tgt_dom, count) in parsed.target_domains {
                        self.batch.push(DomainPair {
                            source_domain: parsed.source_domain.clone(),
                            target_domain: tgt_dom,
                            count,
                        });
                        stats.emitted += count as usize;
                    }
                }
                Err(_) => stats.skipped += 1,
            }

            if self.batch.len() >= self.flush_every {
                self.write_batch(false)?;
            }
        }

        // Flush remaining records
        self.write_batch(true)?;

        stats.duration = start.elapsed();
        // TODO: Update download/uncompressed stats

        Ok(stats)
    }

    fn write_batch(&mut self, _flush: bool) -> Result<()> {
        if self.batch.is_empty() {
            return Ok(());
        }

        // TODO: Write to Parquet
        // TODO: Flush if needed

        self.batch.clear();
        Ok(())
    }
}
