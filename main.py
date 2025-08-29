#!/usr/bin/env python3

from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse
import click
import gzip
import hashlib
import io
import json
import logging
import multiprocessing as mp
import os

from rich.logging import RichHandler
import fsspec
import idna
import polars as pl
import tldextract


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler(show_time=True, show_path=False)]
)
log = logging.getLogger('rich')

# embedded PSL, deterministic
_tld = tldextract.TLDExtract(suffix_list_urls=[])


def open_fs(path: str):
    if path.startswith("s3://"):
        return fsspec.open(path, "rb", anon=True)
    return fsspec.open(path, "rb")


def read_wat_paths(paths_uri: str) -> list[str]:
    # paths file contains one WAT URL per line; it may be .gz
    with open_fs(paths_uri) as f:
        stream = f
        name = getattr(f, "path", str(paths_uri))
        if name.endswith(".gz"):
            stream = gzip.GzipFile(fileobj=f)  # type: ignore
        return [
            ln.decode("utf-8").strip()
            for ln in stream if ln.strip()
        ]


def iter_wat_records(wat_path: str) -> Iterator[bytes]:
    with open_fs(wat_path) as f:
        bio = io.BufferedReader(f)  # type: ignore
        gz = gzip.GzipFile(fileobj=bio)
        for line in gz:
            if not line:
                continue
            yield line


def etld1(url: str | None) -> str | None:
    if not url:
        return None
    try:
        # Fast path: parse host
        host = urlparse(url).hostname
        if not host:
            return None
        # IDNA normalize, lowercase
        host = idna.encode(host.strip().lower()).decode("ascii")
        ext = _tld(host)
        if not ext.top_domain_under_public_suffix:
            return None
        return ext.top_domain_under_public_suffix  # eTLD+1
    except Exception:
        return None


@dataclass
class MapCounts:
    pages: int = 0
    skipped: int = 0
    emitted: int = 0

    def __add__(self, other: "MapCounts") -> "MapCounts":
        return MapCounts(
            pages=self.pages + other.pages,
            skipped=self.skipped + other.skipped,
            emitted=self.emitted + other.emitted,
        )


class MapperWorker:
    # Each worker writes its own set of shard files under tmp_dir/worker_<pid>/

    def __init__(
            self,
            tmp_dir: Path,
            shards: int,
            flush_every: int = 20000
    ):
        self.root = tmp_dir / f"worker_{os.getpid()}"
        self.shards = shards
        self.flush_every = flush_every
        # Open gzip writers lazily
        self.writers: dict[int, gzip.GzipFile] = {}
        self.buffers: dict[int, io.BufferedWriter] = {}
        self.counts = MapCounts()

    def run(self, wat_path: str) -> MapCounts:
        os.makedirs(self.root, exist_ok=True)

        try:
            self._process_wat_records(wat_path)
        finally:
            self._close_writers()

        return self.counts

    def _process_wat_records(self, wat_path: str) -> None:
        for raw in iter_wat_records(wat_path):
            if not raw.startswith(b'{'):
                continue

            try:
                self.counts.pages += 1
                self._process_wat_record(raw)
                if self.counts.emitted and (self.counts.emitted % self.flush_every == 0):
                    self._flush_writers()
            except:
                self.counts.skipped += 1

    def _process_wat_record(self, raw: bytes) -> None:
        rec = json.loads(raw)
        src_url = (
            rec.get("Envelope", {})
            .get("WARC-Header-Metadata")
            .get("WARC-Target-URI")
        )
        src_dom = etld1(src_url)
        if not src_dom:
            return

        links = (
            rec.get("Envelope", {})
            .get("Payload-Metadata", {})
            .get("HTTP-Response-Metadata", {})
            .get("HTML-Metadata", {})
            .get("Links", [])
        )
        for link in links:
            tgt_url = link.get("url")
            tgt_dom = etld1(tgt_url)
            if not tgt_dom:
                continue
            if tgt_dom == src_dom:
                continue  # same domain, skip
            w = self._get_writer(tgt_dom)
            # CSV line: target,from,1
            line = f"{tgt_dom},{src_dom},1\n".encode("utf-8")
            w.write(line)
            self.counts.emitted += 1

    def _get_writer(self, domain: str) -> gzip.GzipFile:
        si = self._shard_idx(domain)
        if si in self.writers:
            return self.writers[si]
        shard_path = self.root / f"shard_{si:04d}.csv.gz"
        # append in case of crashes resuming is okay
        bf = fsspec.open(shard_path, "ab").open()  # type: ignore
        buf = io.BufferedWriter(bf, buffer_size=2 << 20)
        gz = gzip.GzipFile(fileobj=buf, mode="ab")
        self.buffers[si] = buf
        self.writers[si] = gz
        return gz

    def _shard_idx(self, target: str) -> int:
        h = hashlib.blake2b(target.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(h, "little") % self.shards

    def _flush_writers(self):
        for gz in self.writers.values():
            gz.flush()
        for buf in self.buffers.values():
            buf.flush()

    def _close_writers(self):
        for gz in self.writers.values():
            try:
                gz.close()
            except Exception as e:
                log.error(f"Error flushing {gz}: {e}")

        for buf in self.buffers.values():
            try:
                buf.close()
            except Exception as e:
                log.error(f"Error flushing {buf}: {e}")


@dataclass
class ReduceCounts:
    rows: int = 0
    files: int = 0

    def __add__(self, other: "ReduceCounts") -> "ReduceCounts":
        return ReduceCounts(
            rows=self.rows + other.rows,
            files=self.files + other.files,
        )


class ReducerWorker:

    def __init__(self, tmp_dir: Path, out_dir: Path):
        self.tmp_dir = tmp_dir
        self.out_dir = out_dir

    def run(self, shard_idx: int) -> ReduceCounts:
        # Implement the reduce logic here
        files = sorted(
            self.tmp_dir.glob(f"worker_*/shard_{shard_idx:04d}.csv.gz")
        )
        # Lazy scan and groupby in Polars (multi-threaded)
        lf_list = []
        for fp in files:
            lf = pl.scan_csv(
                fp,
                has_header=False,
                new_columns=["target", "from", "one"],
                schema_overrides={
                    "target": pl.Utf8,
                    "from": pl.Utf8,
                    "one": pl.Int32,
                },
            )
            lf_list.append(lf)
        lf_all = pl.concat(lf_list)
        agg = (
            lf_all.group_by(["target", "from"])
            .agg(pl.col("one").sum().alias("count"))
            .with_columns(
                pl.lit(shard_idx).alias("target_hash")
            )
        )
        # Write as partitioned Parquet
        # Partition by target_hash to separate files
        # Note: write_parquet doesn't partition; we materialize one file per shard
        df = agg.collect(streaming=True)
        out_path = self.out_dir / f"part_target_hash={shard_idx:04d}.parquet"
        df.write_parquet(out_path, compression="snappy", statistics=True)
        return ReduceCounts(rows=df.height, files=len(files))


def map(
        wat_paths: str,
        tmp: Path,
        shards: int,
        workers: int,
        limit: int | None,
        prefix: str,
) -> None:
    """Run the map phase."""
    prefix = prefix.rstrip('/') + '/'
    paths = [
        prefix + p
        for p in read_wat_paths(wat_paths)
    ]
    if limit is not None and limit < len(paths):
        paths = paths[:limit]

    log.info(f"[map] files={len(paths)} shards={shards} workers={workers}")

    all_stats = MapCounts()
    with ProcessPoolExecutor(max_workers=workers) as ex:
        worker = MapperWorker(tmp, shards)
        futs = [ex.submit(worker.run, p) for p in paths]
        for i, fut in enumerate(as_completed(futs), 1):
            res = fut.result()
            all_stats += res
            if i % 50 == 0 or i == len(futs):
                log.info(f"[map] {i}/{len(futs)} {all_stats}")


def reduce(
        out: Path,
        tmp: Path,
        shards: int,
        workers: int,
) -> None:
    """Run the reduce phase."""
    log.info(f"[reduce] {shards=} {workers=}")
    os.makedirs(out, exist_ok=True)

    with ProcessPoolExecutor(max_workers=workers) as ex:
        worker = ReducerWorker(tmp, out)
        futs = [ex.submit(worker.run, si) for si in range(shards)]
        for i, fut in enumerate(as_completed(futs), 1):
            res = fut.result()
            log.info(f"[reduce] {i}/{len(futs)} {res}")


@click.command()
@click.option('--wat-paths', required=True, help='s3://...wat.paths or .gz')
@click.option('--out', required=True, type=click.Path(), help='Output directory')
@click.option('--tmp', default=Path('/tmp/domres'), type=click.Path(), help='Temporary directory')
@click.option('--shards', default=256, type=int, help='Number of shards (default: 256)')
@click.option('--phase', default='all', type=click.Choice(['all', 'map', 'reduce']), help='Phase to run')
@click.option('--workers', default=max(1, mp.cpu_count() // 2), type=int, help='Number of workers (default: half of CPU cores)')
@click.option('--limit', default=None, type=int, help='Limit number of WAT files to process')
@click.option('--prefix', default='s3://commoncrawl', type=str, help='Prefix for WAT files')
def main(
    wat_paths: str,
    out: str,
    tmp: str,
    shards: int,
    phase: str,
    workers: int,
    limit: int | None,
    prefix: str,
) -> None:
    """Domain resurrect CLI tool."""

    if phase in ('all', 'map'):
        map(wat_paths, Path(tmp), shards, workers, limit, prefix)
    if phase in ('all', 'reduce'):
        reduce(Path(out), Path(tmp), shards, workers)


if __name__ == "__main__":
    # Polars uses all cores by default
    os.environ.setdefault("POLARS_MAX_THREADS", str(mp.cpu_count() or 8))
    main()
