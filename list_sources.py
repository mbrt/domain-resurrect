#!/usr/bin/env python3

from pathlib import Path
import logging

from rich.logging import RichHandler
import click
import polars as pl


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[
        RichHandler(
            show_time=True,
            show_path=False,
        ),
    ]
)
log = logging.getLogger('rich')


@click.command()
@click.option('--edges-dir', required=True, type=click.Path(), help='Input directory')
@click.option('--ranks-dir', required=True, type=click.Path(), help='Input directory')
@click.option('--domain', required=True, help='Domain to check')
def main(edges_dir: str, ranks_dir: str, domain: str):
    edges_files = sorted(list(Path(edges_dir).glob('**/*.parquet')))
    log.info(f"Loading {len(edges_files)} parquet files from {edges_dir}")

    # Load edges
    edges = pl.scan_parquet(edges_files)
    num_sources = (
        edges.filter(pl.col('tgt_dom') == domain)
        .select(pl.len())
        .collect()
    ).item()
    log.info(f"Number of sources for {domain}: {num_sources}")

    # Load ranks
    ranks = pl.scan_parquet(Path(ranks_dir) / '*.parquet')

    top_sources = (
        edges
        .filter(pl.col('tgt_dom') == domain)
        .join(ranks, left_on='src_dom', right_on='domain', how='left')
        .with_columns(
            (pl.col('score') * pl.col('count') / pl.col('out_weight'))
            .alias('contrib')
        )
        .sort('contrib', descending=True)
        .select(['src_dom', 'count', 'out_weight', 'rank'])
        .limit(20)
        .collect()
    )
    for row in top_sources.to_dicts():
        log.info(f"  - {row['src_dom']} [rank={row['rank']}] ({row['count']}/{row['out_weight']})")


if __name__ == "__main__":
    main()
