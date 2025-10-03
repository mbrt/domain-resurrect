import polars as pl
from typing import List

def run_maxrank(
    links_df: pl.DataFrame,
    trusted_domains: List[str],
    spam_domains: List[str],
    iterations: int = 10,
) -> pl.DataFrame:
    """
    Ranks internet domains using the MaxRank algorithm with Polars.

    Args:
        links_df: A Polars DataFrame with "source" and "destination" columns
                  representing hyperlinks.
        trusted_domains: A list of known trusted domain names.
        spam_domains: A list of known spam domain names.
        iterations: The number of iterations to run the algorithm.

    Returns:
        A Polars DataFrame with "domain", "score", and "type" columns,
        sorted by the final MaxRank score.
    """
    print("--- Initializing Domain Scores ---")

    # --- 1. Initialization Step ---
    # Get all unique domains involved in the graph.
    all_domains = pl.concat([
        links_df.select("source").rename({"source": "domain"}),
        links_df.select("destination").rename({"destination": "domain"})
    ]).unique()

    # Create the initial scores DataFrame.
    # This is the central dataset that gets updated in each iteration.
    scores_df = all_domains.with_columns(
        score=pl.lit(0.5, dtype=pl.Float64),
        type=pl.lit("UNKNOWN", dtype=pl.Utf8)
    )

    # Apply scores for trusted and spam seed sets.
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
              .otherwise(pl.col("type"))
    )
    
    print(f"Initialized {len(scores_df)} domains.")
    print(f"Trusted seeds: {len(trusted_domains)}, Spam seeds: {len(spam_domains)}")
    print("-" * 30)

    # --- 2. Iterative Update Loop ---
    # This loop simulates the multiple MapReduce jobs.
    for i in range(iterations):
        print(f"--- Starting Iteration {i + 1}/{iterations} ---")

        # --- "Map" Step ---
        # Join links with current scores to propagate scores from source to destination.
        # This is analogous to the mapper looking up the source score and emitting it
        # for the destination domain.
        propagated_scores = links_df.join(
            scores_df.select(["domain", "score"]),
            left_on="source",
            right_on="domain",
            how="inner"
        ).rename({"score": "source_score"})

        # --- "Reduce" Step ---
        # Group by destination and find the maximum score from all incoming links.
        # This is the core MaxRank logic.
        new_max_scores = propagated_scores.group_by("destination").agg(
            pl.max("source_score").alias("new_score")
        ).rename({"destination": "domain"})

        # --- Update Step ---
        # Join the new max scores back to our main scores table.
        scores_df = scores_df.join(
            new_max_scores, on="domain", how="left"
        )

        # Apply the update rule:
        # - Seed domains (TRUSTED/SPAM) keep their original scores.
        # - Other domains take on the new max score.
        # - Domains with no incoming links keep their previous score (new_score will be null).
        scores_df = scores_df.with_columns(
            score=pl.when(pl.col("type").is_in(["TRUSTED", "SPAM"]))
                   .then(pl.col("score"))  # Keep original score for seeds
                   .otherwise(pl.col("new_score").fill_null(pl.col("score"))) # Update or keep old
        ).drop("new_score")

        print(f"Iteration {i + 1} complete.")
        
    print("-" * 30)
    print("--- MaxRank Calculation Complete ---")
    
    # Sort the final results for review.
    return scores_df.sort("score", descending=True)


if __name__ == '__main__':
    # --- Sample Dataset ---
    # Create a sample link graph as a Polars DataFrame.
    link_data = {
        "source": [
            "trusted.com", "trusted.com", "trusted.com",
            "good-site-a.com", "good-site-a.com",
            "unknown-site.com",
            "shady-site.com", "shady-site.com",
            "spam.com", "spam.com"
        ],
        "destination": [
            "good-site-a.com", "good-site-b.com",
            "shady-site.com", # A trusted site can link to a shady one
            "good-site-b.com",
            "another-good.com",
            "shady-site.com",
            "spam-sink.com",
            "good-site-a.com", # A shady site can link to a good one
            "spam-sink.com",
            "another-spam.com"
        ]
    }
    sample_links_df = pl.DataFrame(link_data)

    # Define our seed sets.
    sample_trusted = ["trusted.com"]
    sample_spam = ["spam.com", "another-spam.com"]

    # --- Run the Algorithm ---
    final_ranks = run_maxrank(
        links_df=sample_links_df,
        trusted_domains=sample_trusted,
        spam_domains=sample_spam,
        iterations=5 # Fewer iterations for a small graph
    )

    # --- Print Results ---
    print("\nFinal Domain Ranks:")
    print(final_ranks)

    # --- Expected Outcome Explanation ---
    # - trusted.com: 1.0 (seed)
    # - good-site-a.com: 1.0 (gets score from trusted.com)
    # - good-site-b.com: 1.0 (gets score from trusted.com and good-site-a.com)
    # - another-good.com: 1.0 (gets score from good-site-a.com)
    # - shady-site.com: 1.0 (its highest incoming link is from trusted.com)
    # - unknown-site.com: 0.5 (no incoming links, score doesn't change)
    # - spam-sink.com: 0.5 (max of shady-site's 1.0 and spam.com's 0.0 -> becomes 1.0 in iter 2)
    # - spam.com: 0.0 (seed)
    # - another-spam.com: 0.0 (seed)
