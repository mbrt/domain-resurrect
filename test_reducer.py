#!/usr/bin/env python3

import pytest
from pathlib import Path
import tempfile
import shutil

import polars as pl
import polars.testing as pl_testing

from reducer import (
    reduce,
    shuffle,
    spamicity,
    update_spamicity_scores,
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


class TestSpamicity:
    """Test cases for the spamicity algorithm and related components."""

    @pytest.fixture
    def temp_dir(self):
        """Create a temporary directory for test files."""
        temp_dir = Path(tempfile.mkdtemp())
        yield temp_dir
        shutil.rmtree(temp_dir)

    def test_spamicity(self, temp_dir):
        shards = 4

        prepare_list(
            in_file="testdata/data/untrusted.txt",
            out_file=temp_dir / "untrusted.parquet"
        )
        shuffle(in_dir=Path("testdata/map"), out_dir=temp_dir, shards=shards)
        reduce(temp_dir, shards=shards)
        spamicity(
            out_dir=temp_dir,
            shards=shards,
            untrusted=temp_dir / "untrusted.parquet",
            n_iter=3,
        )
        scores = (
            pl.scan_parquet(temp_dir / "nodes_spamicity/*/*.parquet")
            .select(["node"])
            .sort(["node"], descending=False)
        ).collect()

        original = (
            pl.scan_parquet(temp_dir / "nodes")
            .select(["node"])
            .sort(["node"], descending=False)
        ).collect()

        print(f"output in {temp_dir}/node_spamicity")
        pl_testing.assert_frame_equal(scores, original)

    def test_null_contributions(self):
        nodes = pl.DataFrame(
            [
                ("1", 0.5, 2),
                ("2", 0.5, 0),
            ],
            schema=["node", "bias", "out_weight"],
            schema_overrides={"out_weight": pl.Int32},
            orient="row",
        ).lazy()
        contribs = pl.DataFrame(
            [
                ("1", 0.5),
            ],
            schema=["tgt_dom", "contrib"],
            orient="row",
        ).lazy()

        scores = update_spamicity_scores(
            nodes=nodes,
            contribs=contribs,
            damping=0.85,
        ).collect()

        nans = scores.filter(pl.col("score").is_nan())
        nulls = scores.filter(pl.col("score").is_null())
        assert nans.height == 0
        assert nulls.height == 0


if __name__ == "__main__":
    pytest.main([__file__])
