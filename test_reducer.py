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
    update_trust_scores,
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
            in_files=["testdata/data/untrusted.txt"],
            out_file=temp_dir / "untrusted.parquet",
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


class TestTrustRank:
    """Test cases for the trust_rank algorithm and related components."""

    def test_add_trust_score(self):
        """Test that trust scores are correctly assigned to nodes."""
        # Create simple nodes
        nodes = pl.DataFrame(
            [
                ("domain1.com", 10),
                ("domain2.com", 5),
                ("domain3.com", 8),
                ("domain4.com", 3),
            ],
            schema=["node", "out_weight"],
            schema_overrides={"out_weight": pl.Int64},
            orient="row",
        ).lazy()

        # Create trusted domains with scores
        trusted = pl.DataFrame(
            [
                ("domain1.com", 0.5),
                ("domain2.com", 0.3),
            ],
            schema=["domain", "score"],
            orient="row",
        ).lazy()

        # Add trust scores
        from reducer import add_trust_score
        result = add_trust_score(nodes, trusted, trusted_ratio=0.85).collect()

        # Verify all nodes have trust scores
        assert result.height == 4
        assert result.filter(pl.col("trust_score").is_null()).height == 0

        # Verify trusted domains have higher scores than untrusted
        domain1_score = result.filter(pl.col("node") == "domain1.com")["trust_score"][0]
        domain3_score = result.filter(pl.col("node") == "domain3.com")["trust_score"][0]
        assert domain1_score > domain3_score

    def test_compute_trust_contribs(self):
        """Test that trust contributions are correctly computed."""
        # Create edges
        edges = pl.DataFrame(
            [
                ("domain1.com", "domain2.com", 5),
                ("domain1.com", "domain3.com", 3),
                ("domain2.com", "domain3.com", 2),
            ],
            schema=["src_dom", "tgt_dom", "count"],
            schema_overrides={"count": pl.Int64},
            orient="row",
        ).lazy()

        # Create nodes with scores
        nodes = pl.DataFrame(
            [
                ("domain1.com", 0.4, 8, 0.4, 0.1),
                ("domain2.com", 0.3, 2, 0.3, 0.2),
                ("domain3.com", 0.2, 0, 0.2, 0.3),
            ],
            schema=["node", "score", "out_weight", "bias", "spamicity"],
            schema_overrides={"out_weight": pl.Int64},
            orient="row",
        ).lazy()

        # Compute contributions
        from reducer import compute_trust_contribs
        contribs = compute_trust_contribs(edges, nodes).collect()

        # Verify contributions exist for target domains
        assert contribs.height > 0
        assert "tgt_dom" in contribs.columns
        assert "contrib" in contribs.columns

        # Verify domain3 receives contributions from both domain1 and domain2
        domain3_contrib = contribs.filter(pl.col("tgt_dom") == "domain3.com")
        assert domain3_contrib.height == 1
        assert domain3_contrib["contrib"][0] > 0

    def test_update_trust_scores(self):
        """Test that trust scores are correctly updated."""
        # Create nodes
        nodes = pl.DataFrame(
            [
                ("domain1.com", 0.1, 10),
                ("domain2.com", 0.1, 5),
                ("domain3.com", 0.1, 8),
            ],
            schema=["node", "bias", "out_weight"],
            schema_overrides={"out_weight": pl.Int64},
            orient="row",
        ).lazy()

        # Create contributions (higher than bias to ensure score increases)
        contribs = pl.DataFrame(
            [
                ("domain1.com", 0.5),
                ("domain2.com", 0.3),
            ],
            schema=["tgt_dom", "contrib"],
            orient="row",
        ).lazy()

        # Update scores
        updated = update_trust_scores(nodes, contribs, damping=0.85).collect()

        # Verify all nodes have updated scores
        assert updated.height == 3
        assert "score" in updated.columns
        assert updated.filter(pl.col("score").is_null()).height == 0

        # Verify scores are positive and reasonable
        scores = updated["score"].to_list()
        assert all(s >= 0 for s in scores)
        assert all(s <= 1 for s in scores)

        # Verify domain with contribution has higher score than bias alone
        # Score = damping * contrib + (1 - damping) * bias
        domain1_score = updated.filter(pl.col("node") == "domain1.com")["score"][0]
        domain1_bias = updated.filter(pl.col("node") == "domain1.com")["bias"][0]
        assert domain1_score > domain1_bias

        # Verify domain without contribution only has bias component
        domain3_score = updated.filter(pl.col("node") == "domain3.com")["score"][0]
        domain3_bias = updated.filter(pl.col("node") == "domain3.com")["bias"][0]
        assert abs(domain3_score - (1 - 0.85) * domain3_bias) < 0.001


if __name__ == "__main__":
    pytest.main([__file__])
