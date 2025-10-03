#!/usr/bin/env python3

import logging
import shutil
import sys
from pathlib import Path

import click
import polars as pl
from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (
    Progress,
    SpinnerColumn,
    TimeElapsedColumn
)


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


class PartitionedIO:

    def __init__(self, base_path: Path, num_shards: int, shard: int = 0):
        self.base_path = base_path
        self.num_shards = num_shards
        self.shard = shard

    def save(
            self,
            df: pl.LazyFrame,
            name: str,
            shard_by: str | None = None,
        ) -> None:
        if shard_by is None:
            self._save_shard(df, name)
            return

        path = self.base_path / name
        df = df.with_columns(
            (pl.col(shard_by).hash() % self.num_shards).alias("shard")
        )
        fname = f"{self.shard:04d}.parquet"
        df.sink_parquet(
            pl.PartitionByKey(
                base_path=path,
                file_path=lambda ctx: f"shard={ctx.keys[0].raw_value:04d}/{fname}",
                by="shard",
                include_key=False,
            ),
            compression="snappy",
            engine="streaming",
            mkdir=True,
        )

    def load(self, name: str, shard: int | None = None) -> pl.LazyFrame:
        if shard is None:
            return self._load_all(name)
        return self._load_shard(name)

    def delete(self, name: str, shard: int | None = None) -> None:
        if shard is None:
            self._delete_all(name)
        else:
           self._delete_shard(name)

    def _save_shard(self, df: pl.LazyFrame, name: str) -> None:
        path = (
            self.base_path
            / name / f"shard={self.shard:04d}"
            / f"{self.shard:04d}.parquet"
        )
        df.sink_parquet(path,
                        compression="snappy",
                        engine="streaming",
                        mkdir=True)

    def _load_all(self, name: str) -> pl.LazyFrame:
        path = self.base_path / name
        files = sorted(list(path.glob("shard=*/*.parquet")))
        if not files:
            raise FileNotFoundError(f"No files found in {path}")
        return pl.scan_parquet(files)

    def _load_shard(self, name: str) -> pl.LazyFrame:
        path = self.base_path / name / f"shard={self.shard:04d}"
        files = sorted(list(path.glob("*.parquet")))
        if not files:
            raise FileNotFoundError(f"No files found in {path}")
        return pl.scan_parquet(files)

    def _delete_all(self, name: str) -> None:
        path = self.base_path / name
        if path.exists():
            shutil.rmtree(path)

    def _delete_shard(self, name: str) -> None:
        path = self.base_path / name / f"shard={self.shard:04d}"
        if path.exists():
            shutil.rmtree(path)


def shuffle_one(out_dir: Path, in_file: Path, idx: int, shards: int) -> None:
    df = pl.scan_parquet(in_file)
    size = df.select(pl.len()).collect().item()
    log.info(f"[shuffle] {in_file} rows={size}")

    dfio = PartitionedIO(out_dir, shards, shard=idx)
    dfio.save(df, "edges_shuf", shard_by="src_dom")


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


def reduce_edges_one(base_dir: Path, num_shards: int, shard: int) -> None:
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    map_df = dfio._load_shard("edges_shuf")
    edges = (
        map_df.group_by("src_dom", "tgt_dom")
        .agg(pl.col("count").sum().alias("count"))
        .sort("src_dom")
    )
    dfio.save(edges, "edges")
    # Clean up tmp files
    dfio.delete("edges_shuf", shard=shard)


def shuffle_nodes_one(base_dir: Path, num_shards: int, shard: int) -> None:
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    edges = dfio.load("edges", shard=shard)
    # Compute nodes for each shard. It's important to re-shard nodes, as target
    # domains may be in different shards.
    nodes = (
        pl.concat([
            edges.select("src_dom").rename({"src_dom": "node"}),
            edges.select("tgt_dom").rename({"tgt_dom": "node"}),
        ])
        .unique()
    )
    dfio.save(nodes, "nodes_shuf", shard_by="node")


def reduce_nodes_one(base_dir: Path, num_shards: int, shard: int) -> None:
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    edges = dfio.load("edges", shard=shard)
    nodes_shuf = dfio.load("nodes_shuf", shard=shard)
    nodes = (
        nodes_shuf
        .join(edges, left_on="node", right_on="src_dom", how="left")
        .group_by("node")
        .agg(
            pl.col("count").fill_null(strategy="zero").sum()
            .alias("out_weight")
        )
        .sort("node")
    )
    dfio.save(nodes, "nodes")
    # Clean up tmp files
    dfio.delete("nodes_shuf", shard=shard)


def reduce(out_dir: Path, shards: int) -> None:
    log.info(f"[reduce] start, {shards=}")

    with make_progress() as progress:
        for shard in progress.track(
            range(shards), description="reducing edges",
        ):
            reduce_edges_one(out_dir, shards, shard)

    with make_progress() as progress:
        for shard in progress.track(
            range(shards), description="shuffling nodes",
        ):
            shuffle_nodes_one(out_dir, shards, shard)

    with make_progress() as progress:
        for shard in progress.track(
            range(shards), description="reducing nodes",
        ):
            reduce_nodes_one(out_dir, shards, shard)

    log.info(f"[reduce] done")


def page_rank(out_dir: Path, shards: int, n_iter: int) -> None:
    pass


def sort_ranks(out_dir: Path, shards: int) -> None:
    pass


@click.command()
@click.option('--in-dir', required=True, type=click.Path(), help='Input directory')
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--shards', default=128, type=int, help='Number of shards')
@click.option('--phase', default='all', type=click.Choice(['all', 'shuffle', 'reduce', 'page_rank']), help='Phase to run')
@click.option('--untrusted', type=click.Path(), help='Untrusted domains file')
@click.option('--iters', default=15, type=int, help='Number of PageRank iterations')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
def main(
    in_dir: str,
    out_dir: str,
    shards: int,
    phase: str,
    untrusted: str | None,
    iters: int,
    log_file: str | None,
) -> None:
    """Domain resurrect CLI tool."""
    if log_file:
        init_logs(Path(log_file))

    try:
        if phase in ('all', 'shuffle'):
            shuffle(Path(out_dir), Path(in_dir), shards)
        if phase in ('all', 'reduce'):
            reduce(Path(out_dir), shards)
        if phase in ('all', 'page_rank'):
            page_rank(Path(out_dir), shards, iters)
            sort_ranks(Path(out_dir), shards)
    except Exception as e:
        log.error(f"error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
