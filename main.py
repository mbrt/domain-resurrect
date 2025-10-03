#!/usr/bin/env python3

import gzip
import os
import click
import signal
import multiprocessing as mp
from pathlib import Path

import fsspec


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


def map(
        wat_paths: str,
        out: Path,
        tmp: Path,
        shards: int,
        workers: int,
        limit: int | None
) -> None:
    """Run the map phase."""
    paths = read_wat_paths(wat_paths)
    if limit is not None and limit < len(paths):
        paths = paths[:limit]
    print(paths)


def reduce(
        out: Path,
        tmp: Path,
        shards: int,
        workers: int,
        limit: int | None
) -> None:
    """Run the reduce phase."""
    pass


@click.command()
@click.option('--wat-paths', required=True, help='s3://...wat.paths or .gz')
@click.option('--out', required=True, type=click.Path(), help='Output directory')
@click.option('--tmp', default=Path('/tmp'), type=click.Path(), help='Temporary directory')
@click.option('--shards', default=256, type=int, help='Number of shards (default: 256)')
@click.option('--phase', default='all', type=click.Choice(['all', 'map', 'reduce']), help='Phase to run')
@click.option('--workers', default=max(1, mp.cpu_count() // 2), type=int, help='Number of workers (default: half of CPU cores)')
@click.option('--limit', default=None, type=int, help='Limit number of WAT files to process')
def main(
    wat_paths: str,
    out: Path,
    tmp: Path,
    shards: int,
    phase: str,
    workers: int,
    limit: int | None,
) -> None:
    """Domain resurrect CLI tool."""

    # Graceful SIGINT to child workers
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    if phase in ('all', 'map'):
        map(wat_paths, out, tmp, shards, workers, limit)
    if phase in ('all', 'reduce'):
        reduce(out, tmp, shards, workers, limit)


if __name__ == "__main__":
    # Polars uses all cores by default
    os.environ.setdefault("POLARS_MAX_THREADS", str(mp.cpu_count() or 8))
    main()
