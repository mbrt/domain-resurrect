#!/usr/bin/env python3

from pathlib import Path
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
import dns.asyncresolver as adns
import dns.resolver as dns
import polars as pl


resolver = adns.Resolver()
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


def make_progress() -> Progress:
    return Progress(
        SpinnerColumn(),
        *Progress.get_default_columns(),
        TimeElapsedColumn(),
        console=console,
    )


async def resolve(domain: str, sem: asyncio.Semaphore) -> tuple[str, bool]:
    async with sem:
        try:
            _ = await resolver.resolve(domain)
            return domain, True
        except dns.NXDOMAIN:
            return domain, False
        except Exception:
            # Treat other errors as "something went wrong, but domain may exist"
            return domain, True


async def run(ranks_file: str, limit: int):
    log.info(f"Loading ranks from {ranks_file} ({limit=})")
    df = pl.scan_parquet(ranks_file)
    domains = (
        df.filter(pl.col("out_weight") == 0)
        .select(["domain", "rank"])
        .limit(limit)
    )

    ranked_domains = {
        row["domain"]: row["rank"]
        for row in domains.collect().to_dicts()
    }

    sem = asyncio.Semaphore(128)
    tasks = [resolve(d, sem) for d in ranked_domains.keys()]
    with make_progress() as progress:
        for coro in progress.track(
                asyncio.as_completed(tasks),
                total=len(tasks),
                description="Checking domain availability...",
        ):
            domain, ok = await coro
            if not ok and not domain.endswith('.cn'):
                log.info(f"[AVAILABLE] {domain} (rank: {ranked_domains[domain]})")


@click.command()
@click.option('--ranks-file', required=True, type=click.Path(), help='Input ranks file')
@click.option('--limit', type=int, default=10_000, help='Number of domains to check')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
def main(ranks_file: str, limit: int, log_file: str):
    if log_file:
        init_logs(Path(log_file))
    asyncio.run(run(ranks_file, limit))


if __name__ == "__main__":
    main()
