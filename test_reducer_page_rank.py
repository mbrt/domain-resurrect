#!/usr/bin/env python3

import pytest
from pathlib import Path
import tempfile
import shutil

import polars as pl
import polars.testing as pl_testing

from reducer_page_rank import (
    shuffle,
    reduce,
    page_rank,
    sort_ranks,
)


class TestReduce:
    """Test cases for the reduce function and related components."""

    @pytest.fixture
    def temp_dir(self):
        """Create a temporary directory for test files."""
        temp_dir = Path(tempfile.mkdtemp())
        yield temp_dir
        shutil.rmtree(temp_dir)

    def test_reduce(self, temp_dir):
        shuffle(in_dir=Path("testdata/map"), out_dir=temp_dir, shards=4)
        reduce(temp_dir, shards=4)

        # Collect edges from shards and compare to golden
        golden = (
            pl.scan_parquet("testdata/reduce/edges.parquet")
            .sort(["src_dom", "tgt_dom", "count"])
        ).collect()
        edges = (
            pl.scan_parquet(temp_dir / "shard=*/edges.parquet")
            .sort(["src_dom", "tgt_dom", "count"])
        ).collect()

        pl_testing.assert_frame_equal(edges, golden)


class TestPageRank:
    """Test cases for the PageRank algorithm and related components."""

    @pytest.fixture
    def temp_dir(self):
        """Create a temporary directory for test files."""
        temp_dir = Path(tempfile.mkdtemp())
        yield temp_dir
        # shutil.rmtree(temp_dir)

    def test_page_rank(self, temp_dir):
        shards = 4

        shuffle(in_dir=Path("testdata/map"), out_dir=temp_dir, shards=shards)
        reduce(temp_dir, shards=shards)
        page_rank(
            out_dir=temp_dir,
            shards=shards,
            iterations=10,
        )
        sort_ranks(temp_dir, shards)

        golden = (
            pl.scan_parquet("testdata/reduce/ranks.parquet")
            .select(["domain", "out_weight", "score"])
            .sort(["score", "domain"], descending=[True, False])
        ).collect()
        ranks = (
            pl.scan_parquet(temp_dir / "ranks/*.parquet")
            .select(["domain", "out_weight", "score"])
            .sort(["score", "domain"], descending=[True, False])
        ).collect()

        print(f"output in {temp_dir}/ranks/00000000.parquet")
        pl_testing.assert_frame_equal(ranks, golden)

if __name__ == "__main__":
    pytest.main([__file__])
