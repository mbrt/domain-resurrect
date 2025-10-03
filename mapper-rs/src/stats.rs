//! Processing statistics and progress tracking

use std::time::Duration;

/// Tracks processing statistics for WAT file ingestion
#[derive(Debug, Default, Clone)]
pub struct Counts {
    /// Number of pages processed
    pub pages: usize,
    /// Number of pages skipped due to errors
    pub skipped: usize,
    /// Number of domain pairs emitted
    pub emitted: usize,
    /// Bytes downloaded (compressed)
    pub downloaded: i64,
    /// Bytes uncompressed
    pub uncompressed: i64,
    /// Processing duration
    pub duration: Duration,
}

impl Counts {
    /// Add two Counts together
    pub fn add(&self, other: &Counts) -> Counts {
        Counts {
            pages: self.pages + other.pages,
            skipped: self.skipped + other.skipped,
            emitted: self.emitted + other.emitted,
            downloaded: self.downloaded + other.downloaded,
            uncompressed: self.uncompressed + other.uncompressed,
            duration: self.duration + other.duration,
        }
    }

    /// Subtract other from self
    pub fn sub(&self, other: &Counts) -> Counts {
        Counts {
            pages: self.pages.saturating_sub(other.pages),
            skipped: self.skipped.saturating_sub(other.skipped),
            emitted: self.emitted.saturating_sub(other.emitted),
            downloaded: self.downloaded - other.downloaded,
            uncompressed: self.uncompressed - other.uncompressed,
            duration: self.duration.saturating_sub(other.duration),
        }
    }
}

impl std::fmt::Display for Counts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "pages={} skipped={} emitted={} downloaded={} uncompressed={} cpu_time={}",
            self.pages,
            self.skipped,
            self.emitted,
            self.downloaded,
            self.uncompressed,
            format_duration(self.duration)
        )
    }
}

/// Format a duration in a human-readable way
pub fn format_duration(d: Duration) -> String {
    let total_seconds = d.as_secs();
    let hours = total_seconds / 3600;
    let minutes = (total_seconds % 3600) / 60;
    let seconds = total_seconds % 60;
    let milliseconds = d.as_millis();

    match (hours, minutes, seconds) {
        (h, m, _) if h > 0 && m > 0 => format!("{}h {}m", h, m),
        (h, _, _) if h > 0 => format!("{}h", h),
        (_, m, s) if m > 0 && s > 0 => format!("{}m {}s", m, s),
        (_, m, _) if m > 0 => format!("{}m", m),
        (_, _, s) if s > 0 => format!("{}s", s),
        _ => format!("{}ms", milliseconds),
    }
}

/// Adjust duration for parallel execution
pub fn adjust_for_parallel(d: Duration, workers: usize) -> Duration {
    d / workers.max(1) as u32
}
