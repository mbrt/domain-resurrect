#!/usr/bin/env python3

import logging
import shutil
import sys
from pathlib import Path
from typing import Protocol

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
        transient=True,
    )


def init_logs(verbose: bool, log_file: str | None) -> None:
    if verbose:
        log.setLevel(logging.DEBUG)
    if not log_file:
        return

    file = Path(log_file)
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


class DataFrameIO(Protocol):
    def save(self, df: pl.LazyFrame, name: str,
             shard_by: str | None = None) -> None: ...

    def load(self, name: str, shard: int | None = None) -> pl.LazyFrame: ...
    def delete(self, name: str, shard: int | None = None) -> None: ...
    def rename(self, old_name: str, new_name: str) -> None: ...


class PartitionedIO:
    """Helper class to read/write partitioned datasets."""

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

    def rename(self, old_name: str, new_name: str) -> None:
        old_path = self.base_path / old_name
        new_path = self.base_path / new_name
        if not old_path.exists():
            raise FileNotFoundError(f"{old_path} does not exist")
        shutil.rmtree(new_path, ignore_errors=True)
        old_path.rename(new_path)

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
        # Remove parent if empty
        parent = path.parent
        if not any(parent.iterdir()):
            parent.rmdir()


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
    log.info(f"[reduce_edges] {shard=}")
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    map_df = dfio.load("edges_shuf", shard=shard)
    edges = (
        map_df.group_by("src_dom", "tgt_dom")
        .agg(pl.col("count").sum().alias("count"))
        .sort("src_dom")
    )
    dfio.save(edges, "edges")
    # Clean up tmp files
    dfio.delete("edges_shuf", shard=shard)


def nodes_from_edges(edges: pl.LazyFrame) -> pl.LazyFrame:
    nodes = (
        pl.concat([
            edges.select("src_dom").rename({"src_dom": "node"}),
            edges.select("tgt_dom").rename({"tgt_dom": "node"}),
        ])
        .unique()
    )
    return nodes


def shuffle_nodes_one(base_dir: Path, num_shards: int, shard: int) -> None:
    log.info(f"[shuffle_nodes] {shard=}")
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    edges = dfio.load("edges", shard=shard)
    # Compute nodes for each shard. It's important to re-shard nodes, as target
    # domains may be in different shards.
    nodes = nodes_from_edges(edges)
    dfio.save(nodes, "nodes_shuf", shard_by="node")


def compute_out_weights(nodes: pl.LazyFrame, edges: pl.LazyFrame) -> pl.LazyFrame:
    out_weights = (
        nodes
        .join(edges, left_on="node", right_on="src_dom", how="left")
        .group_by("node")
        .agg(
            pl.col("count").fill_null(strategy="zero").sum()
            .alias("out_weight")
        )
        .sort("node")
    )
    return out_weights


def reduce_nodes_one(base_dir: Path, num_shards: int, shard: int) -> None:
    log.info(f"[reduce_nodes] {shard=}")
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    edges = dfio.load("edges", shard=shard)
    nodes_shuf = dfio.load("nodes_shuf", shard=shard)
    nodes = compute_out_weights(nodes_shuf, edges)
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


def weighted_edges(edges: pl.LazyFrame) -> pl.LazyFrame:
    """Convert edge counts to weights."""
    out_degree = (
        edges.group_by("src_dom")
        .agg(pl.sum("count").alias("out_degree"))
        .select(["src_dom", "out_degree"])
    )
    edges = (
        edges
        .join(out_degree, left_on="src_dom", right_on="src_dom")
        .with_columns(
            (pl.col("count") / pl.col("out_degree"))
            .alias("weight")
        )
        .select(["src_dom", "tgt_dom", "weight"])
    )
    return edges


def compute_contribs(
    edges: pl.LazyFrame,
    nodes: pl.LazyFrame,
) -> pl.LazyFrame:
    """Perform one iteration of a biased PageRank algorithm.

    Args:
        edges: LazyFrame with columns src_dom, tgt_dom, weight
        nodes: LazyFrame with columns node, score, bias

    Returns:
        LazyFrame with columns tgt_dom, contrib
    """
    # Compute the out-degree (sum of weights) for each source node
    contribs = (
        edges
        .join(nodes, left_on="src_dom", right_on="node")
        .with_columns(
            (
                pl.col("weight") * pl.col("score")
            ).alias("contrib")
        )
        .group_by("tgt_dom")
        .agg(pl.sum("contrib").alias("contrib"))
        .select(["tgt_dom", "contrib"])
    )
    return contribs


def update_scores(
    nodes: pl.LazyFrame,
    contribs: pl.LazyFrame,
    damping: float = 0.85,
) -> pl.LazyFrame:
    """Update node scores based on contributions and bias.

    Args:
        nodes: LazyFrame with columns node, bias
        contribs: LazyFrame with columns tgt_dom, contrib
        damping: damping factor

    Returns:
        LazyFrame with columns node, score, bias
    """
    # Contributions may have multiple entries per target, sum them up
    contribs = (
        contribs.group_by("tgt_dom")
        .agg(pl.col("contrib").sum().alias("contrib"))
    )
    updated = (
        nodes
        .join(contribs, left_on="node", right_on="tgt_dom", how="left")
        .with_columns(
            (
                damping * pl.col("contrib").fill_null(strategy="zero") +
                (1 - damping) * pl.col("bias")
            )
            .alias("score")
        )
        .drop("contrib")
    )
    return updated


def add_anti_trust_bias(nodes: pl.LazyFrame, untrusted: pl.LazyFrame) -> tuple[pl.LazyFrame, float]:
    """Add initial bias and score based on untrusted domains.

    Args:
        nodes: LazyFrame with columns node
        untrusted: LazyFrame with column domain

    Returns:
        A tuple with:
        pl.LazyFrame: LazyFrame with columns node, score, bias
        float: sum of untrusted counts
    """
    untrusted = (
        untrusted
        .with_columns(pl.lit(1.0).alias("untrusted"))
    )
    not_norm = (
        nodes
        .join(untrusted, left_on="node", right_on="domain", how="left")
        .fill_null(strategy="zero")
    )
    # Normalize untrusted counts to get bias and initial score
    N = (
        not_norm.select(["untrusted"]).sum()
        .collect().item()
    )
    log.info(f"[anti_trust] normalizing nodes {N=}")
    scored = (
        not_norm
        .with_columns(
            (pl.col("untrusted") / N).alias("score"),
            (pl.col("untrusted") / N).alias("bias"),
        )
        .select(["node", "score", "bias"])
    )
    return scored, 1.0 / N


def prepare_anti_trust(out_dir: Path, shards: int, untrusted_file: Path) -> float:
    log.info(f"[anti_trust] prepare, {shards=}, {untrusted_file=}")

    untrusted = pl.scan_parquet(untrusted_file)
    dfio = PartitionedIO(out_dir, shards)
    nodes = dfio.load("nodes")

    # Start by setting initial scores and bias
    scored, bias = add_anti_trust_bias(nodes, untrusted)
    dfio.save(scored, "nodes_anti_trust", shard_by="node")
    log.info(f"[anti_trust] initial bias {bias=}")

    # We also need to reverse the edges and shuffle them by source
    log.info(f"[anti_trust] shuffling edges")
    edges = dfio.load("edges")
    reversed_edges = (
        edges
        .rename({"src_dom": "tgt_dom", "tgt_dom": "src_dom"})
    )
    dfio.save(reversed_edges, "edges_anti_trust", shard_by="src_dom")
    log.info(f"[anti_trust] prepare done")
    return bias


def anti_trust_iter(out_dir: Path, shards: int, damping: float) -> None:
    with make_progress() as progress:
        for shard in progress.track(range(shards), description="computing contribs"):
            dfio = PartitionedIO(out_dir, shards, shard=shard)
            edges = dfio.load("edges_anti_trust", shard=shard)
            nodes = dfio.load("nodes_anti_trust", shard=shard)
            edges_w = weighted_edges(
                edges.rename({"src_dom": "source", "tgt_dom": "target"})
            )
            contribs = compute_contribs(edges_w, nodes)
            dfio.save(contribs, "contribs", shard_by="target")

        for shard in progress.track(range(shards), description="updating scores"):
            dfio = PartitionedIO(out_dir, shards, shard=shard)
            contribs = dfio.load("contribs", shard=shard)
            nodes = dfio.load("nodes_anti_trust", shard=shard)
            updated = update_scores(nodes, contribs, damping)
            dfio.save(updated, "nodes_anti_trust_new")

        # Clean up contribs and rotate nodes
        dfio = PartitionedIO(out_dir, shards)
        dfio.rename("nodes_anti_trust_new", "nodes_anti_trust")
        dfio.delete("contribs")


def anti_trust(
        out_dir: Path,
        untrusted: Path,
        shards: int,
        n_iter: int,
        damping: float = 0.85,
) -> float:
    bias = prepare_anti_trust(out_dir, shards, untrusted)

    log.info(f"[anti_trust] start iterations, {n_iter=}")
    with make_progress() as progress:
        for i in progress.track(
            range(n_iter), description="running anti_trust pass",
        ):
            log.info(f"[anti_trust] iteration {i+1}/{n_iter}")
            anti_trust_iter(out_dir, shards, damping=0.85)

    min_spam_score = bias * (1 - damping)
    log.info(f"[anti_trust] done: min_spam_score={min_spam_score}")

    # TODO: use the bias value to adjust trust scores
    return min_spam_score


def add_trust_score(
        nodes: pl.LazyFrame,
        trusted: pl.LazyFrame,
        trusted_ratio: float = 0.85,
) -> pl.LazyFrame:
    """Normalize trust score from nodes."""
    trusted = (
        trusted
        .rename({"score": "trust_score"})
        .select(["domain", "trust_score"])
    )
    not_norm = (
        nodes
        .join(trusted, left_on="node", right_on="domain", how="left")
    )
    tot_score = (
        not_norm.select(["trust_score"]).sum()
        .collect().item()
    )
    num_unscored = (
        not_norm
        .filter(pl.col("trust_score").is_null())
        .select(pl.len())
        .collect().item()
    )
    log.info(f"[trust_rank] trust {tot_score=}, {num_unscored=}")

    # Assign 85% of the trust score to the trusted set and split the rest over
    # all unscored
    min_score = (
        (1.0 - trusted_ratio) /
        num_unscored if num_unscored > 0 else 0.0
    )
    scored = (
        not_norm
        .fill_null(min_score)
        .with_columns(
            (pl.col("trust_score") / tot_score *
             trusted_ratio).alias("trust_score"),
        )
    )
    return scored


def normalize_anti_trust_score(nodes: pl.LazyFrame) -> pl.LazyFrame:
    nodes = (
        nodes
        .with_columns(
            pl.col("anti_trust_score")
            .clip(lower_bound=0)
        )
    )
    bounds = (
        nodes.select(
            pl.col("anti_trust_score").min().alias("min"),
            pl.col("anti_trust_score").max().alias("max"),
        )
        .collect()
    )
    min_score, max_score = bounds["min"][0], bounds["max"][0]
    score_range = max_score - min_score
    log.info(f"[trust_rank] anti_trust ({min_score=}, {max_score=})")

    # Normalize to [0, 1]
    normalized = (
        nodes
        .with_columns(
            (pl.col("anti_trust_score") / score_range + min_score)
            .alias("anti_trust_score"),
        )
    )
    return normalized


def prepare_trust(out_dir: Path, shards: int, trusted_file: Path) -> None:
    log.info(f"[trust_rank] prepare, {shards=}, {trusted_file=}")

    trusted = pl.scan_parquet(trusted_file)
    dfio = PartitionedIO(out_dir, shards)
    nodes = (
        dfio.load("nodes_anti_trust")
        .rename({"score": "anti_trust_score"})
    )

    trust_scored = add_trust_score(nodes, trusted)
    normalized = normalize_anti_trust_score(trust_scored)

    scored = (
        normalized
        .rename({
            "trust_score": "score",
            "anti_trust_score": "spamicity",
        })
        .with_columns(
            pl.col("score").alias("bias"),
        )
    )

    log.info(f"[trust_rank] normalizing nodes")
    dfio.save(scored, "nodes_trust", shard_by="node")


def trust_rank(out_dir: Path, trusted: Path, shards: int, n_iter: int) -> None:
    prepare_trust(out_dir, shards, trusted)


def sort_ranks(out_dir: Path, shards: int) -> None:
    pass


@click.command()
@click.option('--in-dir', required=True, type=click.Path(), help='Input directory')
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--shards', default=128, type=int, help='Number of shards')
@click.option('--phase', default='all',
              type=click.Choice(['all', 'shuffle', 'reduce',
                                'anti_trust', 'trust_rank']),
              help='Phase to run')
@click.option('--untrusted', type=click.Path(), help='Untrusted domains file')
@click.option('--trusted', type=click.Path(), help='Trusted domains file')
@click.option('--iters', default=15, type=int, help='Number of PageRank iterations')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
@click.option('--verbose', is_flag=True, help='Enable verbose logging')
def main(
    in_dir: str,
    out_dir: str,
    shards: int,
    phase: str,
    untrusted: str | None,
    trusted: str | None,
    iters: int,
    log_file: str | None,
    verbose: bool,
) -> None:
    """Domain resurrect CLI tool."""
    init_logs(verbose, log_file)

    try:
        if phase in ('all', 'shuffle'):
            shuffle(Path(out_dir), Path(in_dir), shards)
        if phase in ('all', 'reduce'):
            reduce(Path(out_dir), shards)
        if phase in ('all', 'anti_trust'):
            if untrusted is None:
                raise ValueError(
                    "untrusted file is required for anti_trust phase")
            anti_trust(Path(out_dir), Path(untrusted), shards, iters)
        if phase in ('all', 'trust_rank'):
            if trusted is None:
                raise ValueError(
                    "trusted file is required for trust_rank phase")
            trust_rank(Path(out_dir), Path(trusted), shards, iters)
            sort_ranks(Path(out_dir), shards)

    except Exception as e:
        if verbose:
            log.exception(e, exc_info=True)
        log.error(f"error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
