#!/usr/bin/env python3

import logging
from pathlib import Path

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

_tld = tldextract.TLDExtract()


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


def extract_etld_plus_one(hosts: pl.Series) -> pl.Series:
    def _extract(host: str) -> str | None:
        # Ignore comments
        if host.startswith("#"):
            return None
        ext = _tld(host)
        # If we failed to extract, return the original host
        return ext.top_domain_under_public_suffix or host

    return pl.Series([
        _extract(host) for host in hosts
    ])


def prepare_list(in_files: list[str], out_file: str) -> None:
    """Prepare dataset from simple list format."""
    df = pl.scan_csv(in_files, has_header=False, separator="\0", new_columns=["domain"])
    log.info(f"Input rows: {df.select(pl.len()).collect().item()}")

    with_tld = (
        df
        .with_columns((
            pl.col("domain").map_batches(
                extract_etld_plus_one,
                return_dtype=pl.Utf8
            ).alias("eTLD+1")
        ))
        .filter(pl.col("eTLD+1").is_not_null())
        .drop("domain")
        .rename({"eTLD+1": "domain"})
        .unique()
    )
    # Write out the result
    with_tld.sink_parquet(out_file, compression="snappy")


def prepare_majestic(in_files: list[str], out_file: str) -> None:
    """Prepare dataset from Majestic format."""
    df = pl.scan_csv(in_files)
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
@click.option("--out", type=click.Path(dir_okay=False), required=True)
@click.option('--format', type=click.Choice(['majestic', 'list']), required=True, help='Input file format')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
@click.option('--verbose', is_flag=True, help='Enable verbose logging')
@click.argument("in_files", type=click.Path(exists=True, dir_okay=False), nargs=-1, required=True)
def main(
    out: str,
    format: str,
    in_files: tuple[str],
    log_file: str | None,
    verbose: bool,
) -> None:
    init_logs(verbose, log_file)
    if format == 'majestic':
        prepare_majestic(list(in_files), out)
    else:
        prepare_list(list(in_files), out)


if __name__ == "__main__":
    main()
