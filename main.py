#!/usr/bin/env python3

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Iterator
from urllib.parse import urlparse
import io
import gzip
import json
import logging
import multiprocessing as mp
import os

from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (
    Progress,
    SpinnerColumn,
    TimeElapsedColumn
)
import click
import fsspec
import idna
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import tldextract


# Configure logging
console = Console()
os.makedirs("logs", exist_ok=True)
file_handler = logging.FileHandler(
    f"logs/domres_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log",
    mode="a",
    encoding="utf-8",
)
file_handler.setFormatter(
    logging.Formatter("%(asctime)s %(levelname)s %(message)s"),
)
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[
        RichHandler(
            console=console,
            show_time=True,
            show_path=False,
        ),
        file_handler,
    ]
)
log = logging.getLogger('rich')

# embedded PSL, deterministic
_tld = tldextract.TLDExtract(suffix_list_urls=[])


def make_progress() -> Progress:
    return Progress(
        SpinnerColumn(),
        *Progress.get_default_columns(),
        TimeElapsedColumn(),
        console=console,
    )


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
            stream = gzip.GzipFile(fileobj=f)  # type: ignore[assignment]
        return [
            ln.decode("utf-8").strip()
            for ln in stream if ln.strip()
        ]


def iter_wat_records(wat_path: str) -> Iterator[bytes]:
    with open_fs(wat_path) as f:
        bio = io.BufferedReader(f)  # type: ignore[assignment]
        gz = gzip.GzipFile(fileobj=bio)
        for line in gz:
            if not line.startswith(b'{'):
                continue
            yield line


def etld1(url: str | None) -> str | None:
    if not url:
        return None

    # Reject non-HTTP(S) URLs
    url = url.strip()
    if not url.startswith("http") and not url.startswith("//"):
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
    # Each worker writes its own parquet under tmp_dir

    def __init__(
            self,
            tmp_dir: Path,
            flush_every: int = 100_000
    ):
        out_path = tmp_dir / f"part_{os.getpid()}.parquet"
        self.flush_every = flush_every
        self.schema = pa.schema([
            ("tgt_dom", pa.string()),
            ("src_dom", pa.string()),
        ])
        self.writer = pq.ParquetWriter(out_path, self.schema)
        self.counts = MapCounts()

    def run(self, wat_path: str) -> MapCounts:
        try:
            self._process_wat_records(wat_path)
        finally:
            self._close()
        return self.counts

    def _process_wat_records(self, wat_path: str) -> None:
        batch = []

        for raw in iter_wat_records(wat_path):
            try:
                self.counts.pages += 1
                res = self._process_wat_record(raw)
                self.counts.emitted += len(res)
                batch.extend(res)

                if len(batch) >= self.flush_every:
                    self._flush(batch)
                    batch = []
            except:
                self.counts.skipped += 1

        if batch:
            self._flush(batch)

    def _process_wat_record(self, raw: bytes) -> list[tuple[str, str]]:
        # Process a single WAT record and extract the relevant fields
        rec = json.loads(raw)
        src_url = (
            rec.get("Envelope", {})
            .get("WARC-Header-Metadata")
            .get("WARC-Target-URI")
        )
        src_dom = etld1(src_url)
        if not src_dom:
            return []

        links = (
            rec.get("Envelope", {})
            .get("Payload-Metadata", {})
            .get("HTTP-Response-Metadata", {})
            .get("HTML-Metadata", {})
            .get("Links", [])
        )

        res = []
        for link in links:
            tgt_url = link.get("url")
            tgt_dom = etld1(tgt_url)
            if not tgt_dom:
                continue
            if tgt_dom == src_dom:
                continue  # same domain, skip
            res.append((tgt_dom, src_dom))

        return res

    def _flush(self, batch: list[tuple[str, str]]) -> None:
        if not batch:
            return
        table = pa.Table.from_pydict({
            "tgt_dom": [tgt for tgt, _ in batch],
            "src_dom": [src for _, src in batch],
        }, schema=self.schema)
        self.writer.write_table(table)

    def _close(self) -> None:
        self.writer.close()


def map_wat_path(wat_path: str, tmp_dir: Path) -> MapCounts:
    worker = MapperWorker(tmp_dir)
    return worker.run(wat_path)


def map(
        wat_paths: str,
        tmp: Path,
        workers: int,
        prefix: str,
        limit: int | None,
) -> None:
    """Map phase: Process WAT files."""
    prefix = prefix.rstrip('/') + '/'
    paths = [
        prefix + p
        for p in read_wat_paths(wat_paths)
    ]
    if limit is not None and limit < len(paths):
        paths = paths[:limit]
    if len(paths) < workers:
        workers = len(paths)

    log.info(f"[map] files={len(paths)} workers={workers}")
    all_stats = MapCounts()
    tmp.mkdir(parents=True, exist_ok=True)

    with (
        ProcessPoolExecutor(max_workers=workers) as ex,
        make_progress() as progress,
    ):
        futs = [ex.submit(map_wat_path, p, tmp) for p in paths]
        for i, fut in progress.track(
            enumerate(as_completed(futs), 1),
            total=len(futs), description="[map] Processing WAT files",
        ):
            st = fut.result()
            all_stats += st
            if i % 10 == 0 or i == len(futs):
                log.info(f"[map] {i}/{len(futs)} {all_stats}")
    log.info(f"[map] done {all_stats}")


def reduce(out: Path, tmp: Path) -> None:
    """Run the reduce phase."""
    infiles = tmp.glob("part_*.parquet")
    log.info(f"[reduce] files={len(list(infiles))}")

    map_df = pl.scan_parquet(tmp / "part_*.parquet")
    edges = (
        map_df.group_by("src_dom", "tgt_dom")
        .agg(pl.len().alias("out_weight"))
    )
    edges.sink_parquet(out / "edges.parquet", compression="snappy")

    log.info(f"[reduce] done")


@click.command()
@click.option('--wat-paths', required=True, help='s3://...wat.paths or .gz')
@click.option('--out', required=True, type=click.Path(), help='Output directory')
@click.option('--tmp', default='/tmp/domres/map', type=click.Path(), help='Temporary directory')
@click.option('--phase', default='all', type=click.Choice(['all', 'map', 'reduce']), help='Phase to run')
@click.option('--workers', default=max(1, mp.cpu_count()), type=int, help='Number of workers (default: all CPU cores)')
@click.option('--limit', default=None, type=int, help='Limit number of WAT files to process')
@click.option('--prefix', default='s3://commoncrawl', type=str, help='Prefix for WAT files')
def main(
    wat_paths: str,
    out: str,
    tmp: str,
    phase: str,
    workers: int,
    limit: int | None,
    prefix: str,
) -> None:
    """Domain resurrect CLI tool."""

    if phase in ('all', 'map'):
        map(wat_paths, Path(tmp), workers, prefix, limit)
    if phase in ('all', 'reduce'):
        reduce(Path(out), Path(tmp))


if __name__ == "__main__":
    main()
