#!/usr/bin/env python3

import logging
import os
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


def partition_by_key(
        base_path: Path,
        table_name: str,
        id: int | None = None,
) -> pl.PartitionByKey:
    table_name = table_name if id is None else f"{table_name}-{id:02d}"
    return pl.PartitionByKey(
        base_path=base_path,
        file_path=lambda ctx: f"shard={ctx.keys[0].raw_value:04d}/{table_name}.parquet",
        by="shard",
        include_key=False,
    )


def shuffle_one(out_dir: Path, in_file: Path, idx: int, shards: int) -> None:
    df = pl.scan_parquet(in_file)
    size = df.select(pl.len()).collect().item()
    log.info(f"[shuffle] {in_file} rows={size}")

    df_shards = (
        df.with_columns(
            (pl.col("src_dom").hash() % shards).alias("shard")
        )
    )
    df_shards.sink_parquet(
        partition_by_key(
            base_path=out_dir,
            table_name="edges",
            id=idx,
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


def reduce_one(in_dir: Path) -> None:
    map_df = pl.scan_parquet(in_dir / "edges-*.parquet")
    edges = (
        map_df.group_by("src_dom", "tgt_dom")
        .agg(pl.col("count").sum().alias("count"))
        .sort("src_dom")
    )
    edges.sink_parquet(in_dir / "edges.parquet", compression="snappy")

    # Clean up tmp files
    for f in in_dir.glob("edges-*.parquet"):
        f.unlink()


def reduce(out_dir: Path, shards: int) -> None:
    log.info(f"[reduce] start, {shards=}")

    with make_progress() as progress:
        for shard in progress.track(
            range(shards),
            description="reducing",
        ):
            in_dir = out_dir / f"shard={shard:04d}"
            if not in_dir.exists() or not any(in_dir.glob("edges-*.parquet")):
                log.info(f"[reduce] skip empty shard {shard}")
                continue
            reduce_one(in_dir)

    log.info(f"[reduce] done")


def compute_nodes(out_dir: Path, shards: int) -> None:
    edges_paths = sorted(list(out_dir.glob("shard=*/edges.parquet")))

    # Compute nodes for each shard. It's important to re-shard nodes, as target
    # domains may be in different shards.
    with make_progress() as progress:
        for idx, path in progress.track(
            enumerate(edges_paths),
            total=len(edges_paths),
            description="sharding nodes",
        ):
            edges = pl.scan_parquet(path)
            nodes = (
                pl.concat([
                    edges.select("src_dom").rename({"src_dom": "node"}),
                    edges.select("tgt_dom").rename({"tgt_dom": "node"}),
                ])
                .unique()
                .with_columns(
                    (pl.col("node").hash() % shards).alias("shard")
                )
            )
            nodes.sink_parquet(
                partition_by_key(
                    base_path=out_dir,
                    table_name="nodes",
                    id=idx,
                ),
                compression="snappy",
                engine="streaming",
                mkdir=True,
            )
        log.info(f"[compute_nodes] sharded nodes")

    # Reduce nodes
    with make_progress() as progress:
        for shard in progress.track(
            range(shards),
            description="reducing nodes",
        ):
            shard_dir = out_dir / f"shard={shard:04d}"
            if not shard_dir.exists() or not any(shard_dir.glob("nodes-*.parquet")):
                log.info(f"[compute_nodes] skip empty shard {shard}")
                continue

            edges = pl.scan_parquet(
                shard_dir / "edges.parquet").set_sorted("src_dom")
            df = pl.scan_parquet(shard_dir / "nodes-*.parquet")
            nodes = (
                df.unique()
                .join(edges, left_on="node", right_on="src_dom", how="left")
                .group_by("node")
                .agg(pl.col("count").fill_null(0).sum().alias("out_weight"))
                .sort("node")
            )
            nodes.sink_parquet(shard_dir / "nodes.parquet",
                               compression="snappy")

            # Clean up tmp files
            for f in shard_dir.glob("nodes-*.parquet"):
                f.unlink()

    log.info(f"[compute_nodes] done")


def page_rank_iter(out_dir: Path, shards: int, num_nodes: int, iter_num: int) -> None:
    damping = 0.85

    # Shard contributions
    with make_progress() as progress:
        for idx, shard in progress.track(
            enumerate(range(shards)),
            total=shards,
            description="computing contribs",
        ):
            shard_dir = out_dir / f"shard={shard:04d}"
            if not shard_dir.exists() or not (shard_dir / "nodes.parquet").exists():
                log.info(f"[page_rank] skip empty shard {shard}")
                continue

            edges = pl.scan_parquet(
                shard_dir / "edges.parquet").set_sorted("src_dom")
            nodes = pl.scan_parquet(
                shard_dir / "nodes.parquet").set_sorted("node")
            if iter_num == 0:
                # Initialize scores to uniform
                nodes = nodes.with_columns(score=pl.lit(1.0 / num_nodes))

            contribs = (
                edges
                .join(nodes, left_on="src_dom", right_on="node")
                .with_columns(
                    (pl.col("score") * pl.col("count") /
                     pl.col("out_weight")).alias("contrib"),
                )
                .group_by("tgt_dom")
                .agg(pl.col("contrib").sum().alias("contrib"))
                .with_columns(
                    (pl.col("tgt_dom").hash() % shards).alias("shard")
                )
            )
            contribs.sink_parquet(
                partition_by_key(
                    base_path=out_dir,
                    table_name="contribs",
                    id=idx,
                ),
                compression="snappy",
                engine="streaming",
                mkdir=True,
            )
    log.info(f"[page_rank] computed contribs")

    # Reduce contributions and compute new scores
    with make_progress() as progress:
        for shard in progress.track(
            range(shards),
            description="computing new scores",
        ):
            shard_dir = out_dir / f"shard={shard:04d}"
            if not shard_dir.exists() or not any(shard_dir.glob("contribs-*.parquet")):
                log.info(f"[page_rank] skip empty shard {shard}")
                continue

            nodes = pl.scan_parquet(
                shard_dir / "nodes.parquet").set_sorted("node")
            contribs = pl.scan_parquet(shard_dir / "contribs-*.parquet")
            contribs = (
                contribs.group_by("tgt_dom")
                .agg(pl.col("contrib").sum().alias("contrib"))
            )

            new_scores = (
                nodes.join(contribs, left_on="node",
                           right_on="tgt_dom", how="left")
                .with_columns(
                    (
                        ((1 - damping) / num_nodes) +
                        damping * pl.col("contrib").fill_null(0.0)
                    ).alias("score")
                )
                .select(["node", "out_weight", "score"])
                .sort("node")
            )
            tmp_file = shard_dir / "nodes.parquet.tmp"
            new_scores.sink_parquet(
                tmp_file, compression="snappy", engine="streaming")
            os.replace(tmp_file, shard_dir / "nodes.parquet")  # atomic replace

            # Clean up tmp files
            for f in shard_dir.glob("contribs-*.parquet"):
                f.unlink()


def page_rank(out_dir: Path, shards: int, iterations: int) -> None:
    log.info(f"[page_rank] start, {shards=}, {iterations=}")
    out_dir.mkdir(parents=True, exist_ok=True)
    compute_nodes(out_dir, shards)

    # Pre-compute N
    all_nodes = pl.scan_parquet(out_dir / "shard=*/nodes.parquet")
    num_nodes = all_nodes.select(pl.len()).collect().item()
    log.info(f"[page_rank] N={num_nodes}")

    with make_progress() as progress:
        for i in progress.track(
            range(iterations),
            total=iterations,
            description="page rank",
        ):
            log.info(f"[page_rank] iter={i+1}/{iterations}")
            page_rank_iter(out_dir, shards, num_nodes, i)

    log.info(f"[page_rank] done")


def sort_ranks(out_dir: Path, shards: int) -> None:
    log.info(f"[sort_ranks] start, {shards=}")

    all_nodes = pl.scan_parquet(out_dir / "shard=*/nodes.parquet")
    ranked = (
        all_nodes
        .sort("score", descending=True)
        .rename({"node": "domain"})
        .with_columns(
            pl.arange(1, pl.len() + 1).alias("rank")
        )
    )
    ranked.sink_parquet(
        pl.PartitionMaxSize(
            base_path=out_dir / "ranks",
            max_size=10_000_000,
        ),
        compression="snappy",
        engine="streaming",
        mkdir=True,
    )

    log.info(f"[sort_ranks] done")


@click.command()
@click.option('--in-dir', required=True, type=click.Path(), help='Input directory')
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--shards', default=128, type=int, help='Number of shards')
@click.option('--phase', default='all', type=click.Choice(['all', 'shuffle', 'reduce', 'page_rank']), help='Phase to run')
@click.option('--iters', default=10, type=int, help='Number of PageRank iterations')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
def main(
    in_dir: str,
    out_dir: str,
    shards: int,
    phase: str,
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
