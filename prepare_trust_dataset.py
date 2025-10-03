#!/usr/bin/env python3

import logging

import click
import polars as pl
import tldextract
from rich.console import Console
from rich.logging import RichHandler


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

_tld = tldextract.TLDExtract(suffix_list_urls=[])


def extract_etld_plus_one(hosts: pl.Series) -> pl.Series:
    return pl.Series([
        _tld(host).top_domain_under_public_suffix or host
        for host in hosts
    ])


def prepare_list(in_file: str, out_file: str) -> None:
    """Prepare dataset from simple list format."""
    df = pl.scan_csv(in_file, has_header=False, new_columns=["domain"])
    log.info(f"Input rows: {df.select(pl.len()).collect().item()}")

    with_tld = (
        df
        .with_columns((
            pl.col("domain").map_batches(
                extract_etld_plus_one,
                return_dtype=pl.Utf8
            ).alias("eTLD+1")
        ))
        .drop("domain")
        .rename({"eTLD+1": "domain"})
        .unique()
    )
    # Write out the result
    with_tld.sink_parquet(out_file, compression="snappy")


def prepare_majestic(in_file: str, out_file: str) -> None:
    """Prepare dataset from Majestic format."""
    df = pl.scan_csv(in_file)
    log.info(f"Input rows: {df.select(pl.len()).collect().item()}")

    tot_subnets = df.select("RefSubNets").sum().collect().item()
    log.info(f"Total RefSubNets: {tot_subnets}")

    with_tld = (
        df
        .with_columns((
            pl.col("Domain").map_batches(
                extract_etld_plus_one,
                return_dtype=pl.Utf8
            ).alias("eTLD+1")
        ))
    )
    scored = (
        with_tld
        .group_by("eTLD+1")
        .agg(pl.col("RefSubNets").sum().alias("RefSubNets"))
    )
    ranked = (
        scored
        .with_columns((
            (pl.col("RefSubNets") / tot_subnets).alias("score")
        ))
        .sort("score", descending=True)
        .with_row_index("rank", offset=1)
        .rename({"eTLD+1": "domain"})
        .select(["rank", "domain", "score"])
    )
    # Write out the result
    ranked.sink_parquet(out_file, compression="snappy")


@click.command()
@click.argument("in_file", type=click.Path(exists=True, dir_okay=False))
@click.argument("out_file", type=click.Path(dir_okay=False))
@click.option('--format', type=click.Choice(['majestic', 'list']), required=True, help='Input file format')
def main(in_file: str, out_file: str, format: str) -> None:
    if format == 'majestic':
        prepare_majestic(in_file, out_file)
    else:
        prepare_list(in_file, out_file)


if __name__ == "__main__":
    main()
