#!/usr/bin/env python3

from pathlib import Path
import logging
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


def fix_file(in_file: Path, out_file: Path) -> None:
    log.info(f"[fix_file] in_file={in_file} out_file={out_file}")
    df = pl.read_parquet(in_file, use_pyarrow=True)
    log.info(f"[fix_file] read {in_file} rows={df.height} cols={df.width}")

    df = df.cast({
        "src_dom": pl.Binary,
        "tgt_dom": pl.Binary,
    })
    df = df.with_columns(
        pl.col("src_dom").cast(pl.Utf8, strict=False),
        pl.col("tgt_dom").cast(pl.Utf8, strict=False)
    )
    df.write_parquet(out_file, compression="snappy")
    log.info(f"[fix_file] wrote {out_file} rows={df.height} cols={df.width}")


def fix_map_encoding(in_dir: Path, out_dir: Path) -> None:
    log.info(f"[fix_map_encoding] in_dir={in_dir} out_dir={out_dir}")

    in_files = list(in_dir.glob("part_*.parquet"))

    with make_progress() as progress:
        for in_file in progress.track(in_files, description="Processing files"):
            out_file = out_dir / in_file.name
            fix_file(in_file, out_file)


@click.command()
@click.option('--out-dir', required=True, type=click.Path(), help='Output directory')
@click.option('--in-dir', required=True, type=click.Path(), help='Input directory')
@click.option('--log-file', default=None, type=click.Path(), help='Log file')
def main(out_dir: str, in_dir: str, log_file: str | None) -> None:
    if log_file:
        init_logs(Path(log_file))
    if out_dir == in_dir:
        log.error("Output directory must be different from input directory")
        sys.exit(1)

    fix_map_encoding(Path(in_dir), Path(out_dir))


if __name__ == "__main__":
    main()
