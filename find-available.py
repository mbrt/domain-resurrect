#!/usr/bin/env python3

import asyncio
import logging

from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (
    Progress,
    SpinnerColumn,
    TimeElapsedColumn
)
import click
import dns.asyncresolver as dns
import polars as pl


resolver = dns.Resolver()
resolver.timeout = 2
resolver.lifetime = 5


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


async def resolve(domain) -> tuple[str, bool]:
    try:
        _ = await resolver.resolve(domain)
        return domain, True
    except Exception:
        return domain, False


async def run(ranks_file):
    df = pl.scan_parquet(ranks_file)
    domains = (
        df.filter(pl.col("out_weight") == 0)
        .select(["domain", "rank"])
        .limit(1000)
    )

    ranked_domains = {
        row["domain"]: row["rank"]
        for row in domains.collect().to_dicts()
    }

    tasks = [resolve(d) for d in ranked_domains.keys()]
    with make_progress() as progress:
        for coro in progress.track(
                asyncio.as_completed(tasks),
                total=len(tasks),
                description="Checking domain availability...",
        ):
            domain, ok = await coro
            if not ok:
                log.info(f"[AVAILABLE] {domain} (rank: {ranked_domains[domain]})")


@click.command()
@click.option('--ranks-file', required=True, type=click.Path(), help='Input ranks file')
def main(ranks_file):
    asyncio.run(run(ranks_file))


if __name__ == "__main__":
    main()
