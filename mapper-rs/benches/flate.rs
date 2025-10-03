use criterion::{criterion_group, criterion_main, Criterion};
use flate2::read::GzDecoder;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::Duration;

const TEST_FILE_PATH: &str = "../testdata/data/CC-MAIN-2025-33-00.warc.wat.gz";

fn decompress_line_by_line() -> std::io::Result<usize> {
    let file = File::open(TEST_FILE_PATH)?;
    let decoder = GzDecoder::new(file);
    let reader = BufReader::new(decoder);

    let mut line_count = 0;

    for line_result in reader.lines() {
        let _line = line_result?;
        line_count += 1;
    }

    Ok(line_count)
}

fn criterion_benchmark(c: &mut Criterion) {
    assert!(Path::new(TEST_FILE_PATH).exists(), "Test file not found");

    c.bench_function("flate2_line_by_line_decompression", |b| {
        b.iter(|| decompress_line_by_line().expect("Decompression failed"))
    });
}

criterion_group! {
    name = benches;
    config = Criterion::default().measurement_time(Duration::from_secs(10));
    targets = criterion_benchmark
}
criterion_main!(benches);
