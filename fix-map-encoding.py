#!/usr/bin/env python3

from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
import logging
import multiprocessing as mp
import sys
from typing import Iterator

from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (
    Progress,
    SpinnerColumn,
    TimeElapsedColumn
)
import click
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

BATCH_SIZE = 2**17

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


def stream_parquet_safe(path: Path, colname: str) -> Iterator[pa.Table]:
    # open parquet in row-group iterator
    parquet_file = pq.ParquetFile(path)

    for batch in parquet_file.iter_batches(batch_size=BATCH_SIZE):
        # repair one column
        raw = batch[colname].cast(pa.binary()).to_pylist()
        fixed = [
            None if v is None else bytes(v).decode("utf-8", errors="replace")
            for v in raw
        ]
        batch = (
            batch.set_column(
                batch.schema.get_field_index(colname),
                colname,
                pl.Series(fixed).to_arrow()
            )
            .cast(pa.schema([
                ("src_dom", pa.string()),
                ("tgt_dom", pa.string()),
                ("count", pa.int32()),
            ]))
        )
        yield pa.Table.from_batches([batch])


def fix_file(in_file: Path, out_file: Path) -> None:
    log.info(f"[fix_file] in_file={in_file} out_file={out_file}")

    schema = pa.schema([
        ("src_dom", pa.string()),
        ("tgt_dom", pa.string()),
        ("count", pa.int32()),
    ])
    writer = pq.ParquetWriter(out_file, schema)
    for df_chunk in stream_parquet_safe(in_file, "tgt_dom"):
        writer.write_table(df_chunk)
    writer.close()

    log.info(f"[fix_file] wrote {out_file}")


def fix_map_encoding(in_dir: Path, out_dir: Path) -> None:
    log.info(f"[fix_map_encoding] in_dir={in_dir} out_dir={out_dir}")

    in_files = list(in_dir.glob("part_*.parquet"))
    out_files = [
        out_dir / p.name
        for p in in_files
    ]
    workers = mp.cpu_count()

    with (
        ProcessPoolExecutor(max_workers=workers) as ex,
        make_progress() as progress,
    ):
        futs = [
            ex.submit(fix_file, p, tmp)
            for p, tmp in zip(in_files, out_files)
        ]
        for i, fut in progress.track(
            enumerate(as_completed(futs), 1),
            total=len(futs), description="[map] Processing WAT files",
        ):
            _ = fut.result()
            log.info(f"[fix] {i}/{len(futs)}")

    log.info(f"[fix_map_encoding] done")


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
