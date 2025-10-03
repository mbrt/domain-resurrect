#!/usr/bin/env python3

from pathlib import Path
import logging
import os
import sys

from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (
    Progress,
    SpinnerColumn,
    TimeElapsedColumn
)
import click
import polars as pl


# Configure logging
console = Console()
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
    ]
)
log = logging.getLogger('rich')


def make_progress() -> Progress:
    return Progress(
        SpinnerColumn(),
        *Progress.get_default_columns(),
        TimeElapsedColumn(),
        console=console,
    )


def init_logs(file: Path) -> None:
    file.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(
        file,
        mode="a",
        encoding="utf-8",
    )
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(message)s"),
    )
    log.addHandler(file_handler)


def shuffle_one(out_dir: Path, in_file: Path, idx: int, shards: int) -> None:
    df = pl.scan_parquet(in_file)
    df_shards = (
        df.with_columns(
            (pl.col("src_dom").hash() % shards).alias("shard")
        )
    )
    df_shards.sink_parquet(
        pl.PartitionByKey(
            base_path=out_dir,
            file_path=lambda ctx: f"shard={ctx.keys[0].raw_value:04d}/tmp-{idx:02d}.parquet",
            by="shard",
            include_key=False,
        ),
        compression="snappy",
        engine="streaming",
        mkdir=True,
    )


def shuffle(out_dir: Path, in_dir: Path, shards: int) -> None:
    in_files = sorted(list(in_dir.glob("part_*.parquet")))
    log.info(f"[shuffle] start: files={len(in_files)} {shards=}")

    out_dir.mkdir(parents=True, exist_ok=True)

    with make_progress() as progress:
        for idx, in_file in progress.track(
            enumerate(in_files),
            total=len(in_files),
            description="shuffling",
        ):
            shuffle_one(out_dir, in_file, idx, shards)

    log.info(f"[shuffle] done")


def page_rank(out_dir: Path, shards: int) -> None:
    log.info(f"[page_rank] start, {shards=}")
    pass
    log.info(f"[page_rank] done")


@click.command()
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--in-dir', default='/tmp/domres/map', type=click.Path(), help='Input directory')
@click.option('--shards', default=256, type=int, help='Number of shards')
@click.option('--phase', default='all', type=click.Choice(['all', 'shuffle', 'page_rank']), help='Phase to run')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
def main(
    out_dir: str,
    in_dir: str,
    shards: int,
    phase: str,
    log_file: str | None,
) -> None:
    """Domain resurrect CLI tool."""
    if log_file:
        init_logs(Path(log_file))

    try:
        if phase in ('all', 'shuffle'):
            shuffle(Path(out_dir), Path(in_dir), shards)
        if phase in ('all', 'page_rank'):
            page_rank(Path(out_dir), shards)
    except Exception as e:
        log.error(f"error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
