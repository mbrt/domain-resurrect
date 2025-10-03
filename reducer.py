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


def dedup(out_path: Path, in_paths: list[Path]) -> None:
    log.info(f"[dedup] start: out={out_path} in={in_paths}")
    map_df = pl.scan_parquet(in_paths)
    edges = (
        map_df
        .sort("src_dom")
        .group_by("src_dom", "tgt_dom")
        .agg(pl.col("count").sum().alias("count"))
    )
    edges.sink_parquet(
        out_path,
        compression="snappy",
        engine="streaming",
    )


def aggregate(out_dir: Path, tmp: Path) -> None:
    infiles = list(tmp.glob("part_*.parquet"))
    log.info(f"[dedup] files={len(infiles)}")
    out_dir.mkdir(parents=True, exist_ok=True)

    with make_progress() as progress:
        for in_file in progress.track(
            infiles,
            description="[dedup] Deduplicating",
        ):
            out_file = out_dir / in_file.with_suffix(".dedup.parquet").name
            dedup(out_file, [in_file])

    log.info(f"[dedup] done")
    log.info(f"[aggregate] Merging parts")
    out = out_dir / "edges.parquet"
    dedup(out, list(out_dir.glob("part_*.dedup.parquet")))


def page_rank(out: Path) -> None:
    log.info(f"[page_rank] start")

    out.mkdir(parents=True, exist_ok=True)

    edges = pl.scan_parquet(out / "edges.parquet")
    # Node set
    nodes = pl.concat([
        edges.select("src_dom").rename({"src_dom": "node"}),
        edges.select("tgt_dom").rename({"tgt_dom": "node"}),
    ]).unique()
    N = nodes.select(pl.len()).collect(engine="streaming").item()
    log.info(f"[page_rank] N={N}")

    # Out-degree
    outdeg = (
        edges.group_by("src_dom")
        .agg(pl.col("count").sum().alias("out_weight"))
    )

    damping = 0.85
    n_iter = 10
    rank_file = out / "ranks.parquet"

    # Initialize ranks to uniform
    nodes.with_columns(rank=pl.lit(1.0 / N)).sink_parquet(
        rank_file,
        compression="snappy",
        engine="streaming",
    )

    with make_progress() as progress:
        for i in progress.track(
            range(n_iter), total=n_iter, description="[page_rank] Iterate",
        ):
            log.info(f"[page_rank] iter={i+1}/{n_iter}")

            # Read last ranks
            ranks = pl.scan_parquet(rank_file)
            # Contributions
            contribs = (
                edges.join(ranks, left_on="src_dom", right_on="node")
                .join(outdeg, on="src_dom")
                .with_columns(
                    (
                        pl.col("rank") * pl.col("count") /
                        pl.col("out_weight")
                    ).alias("contrib")
                )
                .group_by("tgt_dom")
                .agg(pl.sum("contrib").alias("rank"))
                .rename({"tgt_dom": "node"})
            )
            # New ranks
            new_ranks = contribs.with_columns(
                (((1 - damping) / N) + damping * pl.col("rank")).alias("rank")
            )

            if i == 0:
                log.info("[page_rank] plan:\n" +
                         new_ranks.explain(engine='streaming'))

            # Overwrite parquet
            tmp_file = rank_file.with_suffix(".tmp")
            new_ranks.sink_parquet(
                tmp_file,
                compression="snappy",
                engine="streaming",
            )
            os.replace(tmp_file, rank_file)  # atomic replace

    log.info(f"[page_rank] done")


def dangling(out: Path) -> None:
    log.info(f"[dangling] start")

    edges = pl.scan_parquet(out / "edges.parquet")
    ranks = pl.scan_parquet(out / "ranks.parquet")
    dangling = (
        ranks.join(edges, how="anti", left_on="node", right_on="src_dom")
        .sort("rank", descending=True)
    )

    dangling.sink_parquet(out / "dangling.parquet")
    log.info(f"[dangling] done")


@click.command()
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--in-dir', default='/tmp/domres/map', type=click.Path(), help='Input directory')
@click.option('--phase', default='all', type=click.Choice(['all', 'aggregate', 'page_rank']), help='Phase to run')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
def main(out_dir: str, in_dir: str, phase: str, log_file: str | None) -> None:
    """Domain resurrect CLI tool."""
    if log_file:
        init_logs(Path(log_file))

    try:
        if phase in ('all', 'aggregate'):
            aggregate(Path(out_dir), Path(in_dir))
        if phase in ('all', 'page_rank'):
            page_rank(Path(out_dir))
            dangling(Path(out_dir))
    except Exception as e:
        log.error(f"error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
