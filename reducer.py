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

    dfio = PartitionedIO(out_dir, shards)
    dfio.delete("edges_shuf")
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
            pl.col("count").cast(pl.Int64)
            .fill_null(strategy="zero").sum()
            .alias("out_weight")
        )
        .sort("node")
    )
    return out_weights


def reduce_nodes_one(base_dir: Path, num_shards: int, shard: int) -> None:
    dfio = PartitionedIO(base_dir, num_shards=num_shards, shard=shard)
    edges = dfio.load("edges", shard=shard)
    nodes_shuf = dfio.load("nodes_shuf", shard=shard)
    nodes = compute_out_weights(nodes_shuf, edges)
    dfio.save(nodes, "nodes")
    # Clean up tmp files
    dfio.delete("nodes_shuf", shard=shard)


def reduce(out_dir: Path, shards: int) -> None:
    log.info(f"[reduce] start, {shards=}")

    # Clean up possible previous runs
    dfio = PartitionedIO(out_dir, shards)
    dfio.delete("edges")
    dfio.delete("nodes_shuf")
    dfio.delete("nodes")

    log.info(f"[reduce] reducing edges")
    with make_progress() as progress:
        for shard in progress.track(
            range(shards), description="reducing edges",
        ):
            reduce_edges_one(out_dir, shards, shard)

    log.info(f"[reduce] shuffling nodes")
    with make_progress() as progress:
        for shard in progress.track(
            range(shards), description="shuffling nodes",
        ):
            shuffle_nodes_one(out_dir, shards, shard)

    log.info(f"[reduce] reducing nodes")
    with make_progress() as progress:
        for shard in progress.track(
            range(shards), description="reducing nodes",
        ):
            reduce_nodes_one(out_dir, shards, shard)

    log.info(f"[reduce] done")


def compute_spamicity_contribs(
    edges: pl.LazyFrame,
    nodes: pl.LazyFrame,
) -> pl.LazyFrame:
    """Perform one iteration of a biased PageRank algorithm.

    Args:
        edges: LazyFrame with columns src_dom, tgt_dom, count
        nodes: LazyFrame with columns node, score, bias

    Returns:
        LazyFrame with columns tgt_dom, contrib
    """
    contribs = (
        edges
        .join(nodes, left_on="src_dom", right_on="node")
        .with_columns(
            (
                pl.col("count") * pl.col("score")
            ).alias("contrib")
        )
        .group_by("tgt_dom")
        .agg(pl.sum("contrib").alias("contrib"))
        .select(["tgt_dom", "contrib"])
    )
    return contribs


def update_spamicity_scores(
    nodes: pl.LazyFrame,
    contribs: pl.LazyFrame,
    damping: float = 0.85,
) -> pl.LazyFrame:
    """Update node scores based on contributions and bias.

    Args:
        nodes: LazyFrame with columns node, bias, out_weight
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
                (
                    damping * pl.col("contrib").fill_null(strategy="zero") /
                    pl.col("out_weight")
                ).fill_nan(0)
                + (1 - damping) * pl.col("bias")
            )
            .alias("score")
        )
        .drop("contrib")
    )
    return updated


def add_spamicity_bias(nodes: pl.LazyFrame, untrusted: pl.LazyFrame) -> tuple[pl.LazyFrame, float]:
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
        .select(["domain"])
        .with_columns(pl.lit(1.0).alias("untrusted"))
    )
    not_norm = (
        nodes
        .join(untrusted, left_on="node", right_on="domain", how="left")
        .with_columns(
            pl.col("untrusted").fill_null(strategy="zero")
        )
    )
    # Normalize untrusted counts to get bias and initial score
    N = (
        not_norm.select(["untrusted"]).sum()
        .collect().item()
    )
    log.info(f"[spamicity] normalizing nodes {N=}")
    scored = (
        not_norm
        .with_columns(
            (pl.col("untrusted") / N).alias("score"),
            (pl.col("untrusted") / N).alias("bias"),
        )
        .drop("untrusted")
    )
    return scored, 1.0 / N


def prepare_spamicity(out_dir: Path, shards: int, untrusted_file: Path) -> float:
    log.info(f"[spamicity] prepare, {shards=}, {untrusted_file=}")

    untrusted = pl.scan_parquet(untrusted_file)
    dfio = PartitionedIO(out_dir, shards)
    nodes = dfio.load("nodes")

    # Clean up possible previous runs
    dfio.delete("edges_spamicity")
    dfio.delete("nodes_spamicity")

    # Start by setting initial scores and bias
    scored, bias = add_spamicity_bias(nodes, untrusted)
    dfio.save(scored, "nodes_spamicity", shard_by="node")
    log.info(f"[spamicity] initial bias {bias=}")

    # We also need to reverse the edges and shuffle them by source
    log.info(f"[spamicity] shuffling edges")
    edges = dfio.load("edges")
    reversed_edges = (
        edges
        .rename({"src_dom": "tgt_dom", "tgt_dom": "src_dom"})
    )
    dfio.save(reversed_edges, "edges_spamicity", shard_by="src_dom")
    log.info(f"[spamicity] prepare done")
    return bias


def spamicity_iter(out_dir: Path, shards: int, damping: float) -> None:
    with make_progress() as progress:
        for shard in progress.track(range(shards), description="computing contribs"):
            dfio = PartitionedIO(out_dir, shards, shard=shard)
            edges = dfio.load("edges_spamicity", shard=shard)
            nodes = dfio.load("nodes_spamicity", shard=shard)
            contribs = compute_spamicity_contribs(edges, nodes)
            dfio.save(contribs, "contribs", shard_by="tgt_dom")

        for shard in progress.track(range(shards), description="updating scores"):
            dfio = PartitionedIO(out_dir, shards, shard=shard)
            contribs = dfio.load("contribs", shard=shard)
            nodes = dfio.load("nodes_spamicity", shard=shard)
            updated = update_spamicity_scores(nodes, contribs, damping)
            dfio.save(updated, "nodes_spamicity_new")

        # Clean up contribs and rotate nodes
        dfio = PartitionedIO(out_dir, shards)
        dfio.rename("nodes_spamicity_new", "nodes_spamicity")
        dfio.delete("contribs")


def compute_spam_score_th(nodes: pl.LazyFrame, damping: float) -> float:
    num_spam_seeds = (
        nodes
        .filter(pl.col("bias") > 0)
        .select(pl.len())
        .collect().item()
    )
    return (1.0 - damping) / num_spam_seeds


def spamicity(
        out_dir: Path,
        untrusted: Path,
        shards: int,
        n_iter: int,
        damping: float = 0.85,
) -> None:
    prepare_spamicity(out_dir, shards, untrusted)

    log.info(f"[spamicity] start iterations, {n_iter=}")
    with make_progress() as progress:
        for i in progress.track(
            range(n_iter), description="running spamicity pass",
        ):
            log.info(f"[spamicity] iteration {i+1}/{n_iter}")
            spamicity_iter(out_dir, shards, damping)

    log.info(f"[spamicity] normalizing scores")
    # Normalize final scores to [0, 1], where 1 is everything above the
    # max_spam_score
    dfio = PartitionedIO(out_dir, shards)
    nodes = dfio.load("nodes_spamicity")
    spam_score_thresh = compute_spam_score_th(nodes, damping)
    log.info(f"[spamicity] {spam_score_thresh=}")

    normalized = (
        nodes
        .with_columns(
            (pl.col("score") / spam_score_thresh).alias("norm_score"),
        )
    )
    dfio.save(normalized, "nodes_spamicity_tmp", shard_by="node")
    dfio.rename("nodes_spamicity_tmp", "nodes_spamicity")
    log.info(f"[spamicity] done")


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
        .with_columns(
            (
                pl.col("trust_score").fill_null(min_score)
                / tot_score * trusted_ratio
            )
            .alias("trust_score"),
        )
    )
    return scored


def normalize_spamicity_score(nodes: pl.LazyFrame) -> pl.LazyFrame:
    # Spamicity scores go from 0 to 1+, where 1 is the threshold for certain
    # spam. We can normalize them to [0, 1] by capping the max to 1.
    bounds = (
        nodes.select(
            pl.col("spamicity_score").min().alias("min"),
            pl.col("spamicity_score").max().alias("max"),
        )
        .collect()
    )
    min_score, max_score = bounds["min"][0], bounds["max"][0]
    log.info(f"[trust_rank] spamicity ({min_score=}, {max_score=})")

    # Clip to [0, 1]
    normalized = (
        nodes
        .with_columns(
            pl.col("spamicity_score").clip(0, 1)
        )
    )
    return normalized


def prepare_trust(out_dir: Path, shards: int, trusted_file: Path) -> None:
    log.info(f"[trust_rank] prepare, {shards=}, {trusted_file=}")

    # Clean up possible previous runs
    dfio = PartitionedIO(out_dir, shards)
    dfio.delete("nodes_trust")

    trusted = pl.scan_parquet(trusted_file)
    nodes = (
        dfio.load("nodes_spamicity")
        .rename({"norm_score": "spamicity_score"})
        .select(["node", "out_weight", "spamicity_score"])
    )

    trust_scored = add_trust_score(nodes, trusted)
    normalized = normalize_spamicity_score(trust_scored)

    scored = (
        normalized
        .rename({
            "trust_score": "score",
            "spamicity_score": "spamicity",
        })
        .with_columns(
            pl.col("score").alias("bias"),
        )
    )

    log.info(f"[trust_rank] normalizing nodes")
    dfio.save(scored, "nodes_trust", shard_by="node")


def compute_trust_contribs(
    edges: pl.LazyFrame,
    nodes: pl.LazyFrame,
    spam_weight: float = 0.1,
) -> pl.LazyFrame:
    """Perform one iteration of a biased PageRank algorithm.

    Args:
        edges: LazyFrame with columns src_dom, tgt_dom, count
        nodes: LazyFrame with columns node, score, out_weight, bias, spamicity
        spam_weight: minimum weight to assign to spammy nodes contributions

    Returns:
        LazyFrame with columns tgt_dom, contrib
    """
    max_spam_penalty = 1.0 - spam_weight
    contribs = (
        edges
        .join(nodes, left_on="src_dom", right_on="node")
        .with_columns(
            (
                pl.col("score") * pl.col("count") / pl.col("out_weight")
                * (1.0 - (max_spam_penalty * pl.col("spamicity")))
            )
            .alias("contrib"),
        )
        .group_by("tgt_dom")
        .agg(pl.sum("contrib").alias("contrib"))
        .select(["tgt_dom", "contrib"])
    )
    return contribs


def update_trust_scores(
    nodes: pl.LazyFrame,
    contribs: pl.LazyFrame,
    damping: float,
) -> pl.LazyFrame:
    """Update node scores based on contributions and bias.

    Args:
        nodes: LazyFrame with columns node, bias, out_weight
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
                damping * pl.col("contrib").fill_null(strategy="zero")
                + (1 - damping) * pl.col("bias")
            )
            .alias("score")
        )
        .drop("contrib")
    )
    return updated


def trust_rank_iter(out_dir: Path, shards: int, damping: float) -> None:
    with make_progress() as progress:
        for shard in progress.track(range(shards), description="computing contribs"):
            dfio = PartitionedIO(out_dir, shards, shard=shard)
            edges = dfio.load("edges", shard=shard)
            nodes = dfio.load("nodes_trust", shard=shard)
            contribs = compute_trust_contribs(edges, nodes)
            dfio.save(contribs, "contribs", shard_by="tgt_dom")

        for shard in progress.track(range(shards), description="updating scores"):
            dfio = PartitionedIO(out_dir, shards, shard=shard)
            contribs = dfio.load("contribs", shard=shard)
            nodes = dfio.load("nodes_trust", shard=shard)
            updated = update_trust_scores(nodes, contribs, damping)
            dfio.save(updated, "nodes_trust_new")

        # Clean up contribs and rotate nodes
        dfio = PartitionedIO(out_dir, shards)
        dfio.rename("nodes_trust_new", "nodes_trust")
        dfio.delete("contribs")


def trust_rank(
        out_dir: Path,
        trusted: Path,
        shards: int,
        n_iter: int,
        damping: float = 0.85,
) -> None:
    prepare_trust(out_dir, shards, trusted)

    log.info(f"[trust_rank] start iterations, {n_iter=}")
    with make_progress() as progress:
        for i in progress.track(
            range(n_iter), description="running trust_rank pass",
        ):
            log.info(f"[trust_rank] iteration {i+1}/{n_iter}")
            trust_rank_iter(out_dir, shards, damping)


def sort_ranks(out_dir: Path, shards: int) -> None:
    log.info(f"[sort_ranks] start, {shards=}")

    # Clean up possible previous runs
    dfio = PartitionedIO(out_dir, shards)
    dfio.delete("domain_ranks")

    all_nodes = dfio.load("nodes_trust")
    ranked = (
        all_nodes
        .sort("score", descending=True)
        .rename({"node": "domain"})
        .with_columns(
            pl.arange(1, pl.len() + 1).alias("rank")
        )
        .select(["rank", "domain", "out_weight", "score", "spamicity"])
    )
    # Sink to partitions based on size
    ranked.sink_parquet(
        pl.PartitionMaxSize(
            base_path=out_dir / "domain_ranks",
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
@click.option('--phase', default='all',
              type=click.Choice(['all', 'shuffle', 'reduce',
                                'spamicity', 'trust_rank']),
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
        if phase in ('all', 'spamicity'):
            if untrusted is None:
                raise ValueError(
                    "untrusted file is required for spamicity phase")
            spamicity(Path(out_dir), Path(untrusted), shards, iters)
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
