import polars as pl
from typing import List


def run_maxrank_with_pruning(
    links_df: pl.DataFrame,
    trusted_domains: List[str],
    spam_domains: List[str],
    iterations: int = 10,
    default_cost: float = 0.2
) -> pl.DataFrame:
    """
    Ranks domains using the full MaxRank algorithm, including cost-based pruning.

    Args:
        links_df: DataFrame with "source" and "destination" columns.
        trusted_domains: List of known trusted domains.
        spam_domains: List of known spam domains.
        iterations: The number of iterations to run.
        default_cost: The cost assigned to all "UNKNOWN" domains. A key
                      tuning parameter for the algorithm's strictness.

    Returns:
        A Polars DataFrame with "domain", "score", "type", and "cost",
        sorted by the final MaxRank score.
    """
    print("--- Initializing Domain Scores and Costs ---")

    # --- 1. Initialization Step ---
    all_domains = pl.concat([
        links_df.select("source").rename({"source": "domain"}),
        links_df.select("destination").rename({"destination": "domain"})
    ]).unique()

    # Initialize scores and now also costs.
    scores_df = all_domains.with_columns(
        score=pl.lit(0.5, dtype=pl.Float64),
        type=pl.lit("UNKNOWN", dtype=pl.Utf8),
        cost=pl.lit(default_cost, dtype=pl.Float64)
    )

    # Apply scores and costs for trusted/spam seed sets.
    scores_df = scores_df.with_columns(
        score=pl.when(pl.col("domain").is_in(trusted_domains))
        .then(pl.lit(1.0))
        .when(pl.col("domain").is_in(spam_domains))
        .then(pl.lit(0.0))
        .otherwise(pl.col("score")),
        type=pl.when(pl.col("domain").is_in(trusted_domains))
        .then(pl.lit("TRUSTED"))
        .when(pl.col("domain").is_in(spam_domains))
        .then(pl.lit("SPAM"))
        .otherwise(pl.col("type")),
        cost=pl.when(pl.col("domain").is_in(trusted_domains))
        .then(pl.lit(0.0))  # Zero cost for trusted
        .when(pl.col("domain").is_in(spam_domains))
        .then(pl.lit(1.0))  # Prohibitively high cost for spam
        .otherwise(pl.col("cost"))
    )

    print(
        f"Initialized {len(scores_df)} domains with default cost {default_cost}.")
    print("-" * 30)

    # --- 2. Iterative Update Loop ---
    for i in range(iterations):
        print(f"--- Starting Iteration {i + 1}/{iterations} ---")

        # --- "Map" Step Enhanced ---
        # 1. Join to get source scores and costs.
        propagated_info = links_df.join(
            scores_df.select(["domain", "score", "cost"]),
            left_on="source",
            right_on="domain",
            how="inner"
        ).rename({"score": "source_score", "cost": "source_cost"})

        # 2. Join AGAIN to get the destination's current score for the benefit calculation.
        propagated_info = propagated_info.join(
            scores_df.select(["domain", "score"]),
            left_on="destination",
            right_on="domain",
            how="inner"
        ).rename({"score": "destination_score"})

        # --- Pruning (Filtering) Step ---
        # Calculate benefit and filter links where benefit > cost.
        pruned_links = propagated_info.filter(
            (pl.col("source_score") -
             pl.col("destination_score")) > pl.col("source_cost")
        )

        num_before = len(propagated_info)
        num_after = len(pruned_links)
        print(f"Pruning: Kept {num_after} of {num_before} links.")

        # --- "Reduce" Step ---
        # Group by destination and find max score from the SURVIVING links.
        new_max_scores = pruned_links.group_by("destination").agg(
            pl.max("source_score").alias("new_score")
        ).rename({"destination": "domain"})

        # --- Update Step ---
        scores_df = scores_df.join(
            new_max_scores, on="domain", how="left"
        )

        # Apply the update rule (same as before, but based on pruned results)
        scores_df = scores_df.with_columns(
            score=pl.when(pl.col("type").is_in(["TRUSTED", "SPAM"]))
            .then(pl.col("score"))
            .otherwise(pl.col("new_score").fill_null(pl.col("score")))
        ).drop("new_score")

        print(f"Iteration {i + 1} complete.")

    print("-" * 30)
    print("--- MaxRank Calculation Complete ---")

    return scores_df.sort("score", descending=True)


if __name__ == '__main__':
    # --- Sample Dataset ---
    link_data = {
        "source": [
            "trusted.com",  # Trusted links out
            "trusted.com",
            "good-site.com",  # Good site links to another good one
            "shady-site.com",  # Shady site trying to boost a good one
            "spam.com"  # Spam site links out
        ],
        "destination": [
            "good-site.com",
            "shady-site.com",
            "another-good.com",
            "good-site.com",  # Destination of shady link
            "spam-sink.com"
        ]
    }
    sample_links_df = pl.DataFrame(link_data)

    sample_trusted = ["trusted.com"]
    sample_spam = ["spam.com"]

    # --- Run the Algorithm ---
    final_ranks = run_maxrank_with_pruning(
        links_df=sample_links_df,
        trusted_domains=sample_trusted,
        spam_domains=sample_spam,
        iterations=5,
        default_cost=0.3,
    )

    # --- Print Results ---
    print("\nFinal Domain Ranks (with Cost-Based Pruning):")
    print(final_ranks)

    # --- Expected Outcome Explanation ---
    # Iteration 1:
    # - trusted.com (score=1.0, cost=0.0) -> good-site.com (score=0.5). Benefit = 0.5. Cost = 0.0. (0.5 > 0.0) -> LINK KEPT. good-site's new score becomes 1.0.
    # - trusted.com (score=1.0, cost=0.0) -> shady-site.com (score=0.5). Benefit = 0.5. Cost = 0.0. (0.5 > 0.0) -> LINK KEPT. shady-site's new score becomes 1.0.
    # - shady-site.com (score=0.5, cost=0.3) -> good-site.com (score=0.5). Benefit = 0. Cost = 0.3. (0.0 > 0.3) -> FALSE. **LINK PRUNED**.
    #
    # Iteration 2:
    # - Now good-site.com has score 1.0. It links to another-good.com (score=0.5).
    # - good-site.com (score=1.0, cost=0.3) -> another-good.com(score=0.5). Benefit=0.5. Cost=0.3. (0.5 > 0.3) -> LINK KEPT. another-good.com's score becomes 1.0.
    # This demonstrates how trust propagates through links that provide sufficient benefit, while suspicious links are ignored.
