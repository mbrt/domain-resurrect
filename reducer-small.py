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


def aggregate(out: Path, tmp: Path) -> None:
    infiles = tmp.glob("part_*.parquet")
    log.info(f"[aggregate] files={len(list(infiles))}")

    out.mkdir(parents=True, exist_ok=True)

    map_df = pl.scan_parquet(tmp / "part_*.parquet")
    edges = (
        map_df.group_by("src_dom", "tgt_dom")
        .agg(pl.col("count").sum().alias("count"))
        .sort(  # For determinism
            ["src_dom", "tgt_dom", "count"],
            descending=[False, False, True],
        )
    )
    edges.sink_parquet(out / "edges.parquet", compression="snappy")
    log.info(f"[aggregate] done")


def page_rank(out: Path, n_iter: int) -> None:
    log.info(f"[page_rank] start")

    out.mkdir(parents=True, exist_ok=True)

    edges = pl.scan_parquet(out / "edges.parquet")
    # Node set
    nodes = pl.concat([
        edges.select("src_dom").rename({"src_dom": "node"}),
        edges.select("tgt_dom").rename({"tgt_dom": "node"}),
    ]).unique()
    N = nodes.select(pl.len()).collect().item()
    log.info(f"[page_rank] N={N}")

    damping = 0.85
    rank_file = out / "ranks.parquet"

    # Out-degree
    outdeg = (
        edges.group_by("src_dom")
        .agg(pl.col("count").sum().alias("out_weight"))
    )

    # Initialize scores to uniform
    scores = (
        nodes
        .join(outdeg, left_on="node", right_on="src_dom", how="left")
        .fill_null(0)
        .with_columns(pl.lit(1.0 / N).alias("score"))
        .select(["node", "out_weight", "score"])
    )
    scores.sink_parquet(rank_file)

    with make_progress() as progress:
        for i in progress.track(
            range(n_iter), total=n_iter, description="[page_rank] Iterate",
        ):
            log.info(f"[page_rank] iter={i+1}/{n_iter}")

            # Read last scores
            scores = pl.scan_parquet(rank_file)
            # Contributions
            contribs = (
                edges
                .join(scores, left_on="src_dom", right_on="node")
                .with_columns(
                    (
                        pl.col("score") * pl.col("count") /
                        pl.col("out_weight")
                    ).alias("contrib")
                )
                .group_by("tgt_dom")
                .agg(pl.sum("contrib").alias("score"))
                .rename({"tgt_dom": "node"})
                .select(["node", "score"])
            )
            # New scores
            new_scores = (
                scores
                .join(contribs, on="node", how="left")
                .with_columns(
                    (damping * pl.col("score") + (1 - damping) / N).alias("score")
                )
                .fill_null(1 - damping / N)
                .cast({"out_weight": pl.Int64})
                .select(["node", "out_weight", "score"])
            )

            if i == 0:
                log.info("[page_rank] plan:\n" +
                         new_scores.explain(engine="streaming"))

            # Overwrite parquet
            tmp_file = rank_file.with_suffix(".tmp")
            new_scores.sink_parquet(tmp_file, compression="snappy", engine="streaming")
            os.replace(tmp_file, rank_file)  # atomic replace

    log.info(f"[page_rank] sorting")
    all_nodes = pl.scan_parquet(rank_file)
    ranked = (
        all_nodes
        .join(outdeg, left_on="node", right_on="src_dom", how="left")
        .fill_null(0)
        .sort("score", descending=True)
        .rename({"node": "domain"})
        .with_columns(
            pl.arange(1, pl.len() + 1).alias("rank")
        )
        .select(["domain", "out_weight", "score", "rank"])
    )
    tmp_file = rank_file.with_suffix(".tmp")
    ranked.sink_parquet(tmp_file)
    os.replace(tmp_file, rank_file)

    log.info(f"[page_rank] done")


@click.command()
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--in-dir', default='/tmp/domres/map', type=click.Path(), help='Input directory')
@click.option('--iters', default=10, type=int, help='Number of PageRank iterations')
def main(out_dir: str, in_dir: str, iters: int) -> None:
    try:
        aggregate(Path(out_dir), Path(in_dir))
        page_rank(Path(out_dir), iters)
    except Exception as e:
        log.error(f"error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
