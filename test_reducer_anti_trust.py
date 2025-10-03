#!/usr/bin/env python3

import pytest
from pathlib import Path
import tempfile
import shutil

import polars as pl
import polars.testing as pl_testing

from reducer_anti_trust import (
    shuffle,
    reduce,
    anti_trust,
)
from prepare_trust_dataset import prepare_list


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
            pl.scan_parquet(temp_dir / "edges/shard=*/*.parquet")
            .sort(["src_dom", "tgt_dom", "count"])
        ).collect()

        pl_testing.assert_frame_equal(edges, golden)


class TestAntiTrust:
    """Test cases for the AntiTrust PageRank algorithm and related components."""

    @pytest.fixture
    def temp_dir(self):
        """Create a temporary directory for test files."""
        temp_dir = Path(tempfile.mkdtemp())
        yield temp_dir
        shutil.rmtree(temp_dir)

    def test_anti_trust(self, temp_dir):
        shards = 4

        prepare_list(
            in_files=["testdata/data/untrusted.txt"],
            out_file=temp_dir / "untrusted.parquet"
        )
        shuffle(in_dir=Path("testdata/map"), out_dir=temp_dir, shards=shards)
        reduce(temp_dir, shards=shards)
        anti_trust(
            out_dir=temp_dir,
            shards=shards,
            untrusted=temp_dir / "untrusted.parquet",
            n_iter=1,
        )
        scores = (
            pl.scan_parquet(temp_dir / "nodes_anti_trust/*/*.parquet")
            .select(["node"])
            .sort(["node"], descending=False)
        ).collect()

        original = (
            pl.scan_parquet(temp_dir / "nodes")
            .select(["node"])
            .sort(["node"], descending=False)
        ).collect()

        print(f"output in {temp_dir}/node_anti_trust")
        pl_testing.assert_frame_equal(scores, original)


if __name__ == "__main__":
    pytest.main([__file__])
