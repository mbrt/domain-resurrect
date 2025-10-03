import numpy as np
from collections import defaultdict
from itertools import chain, combinations


class MaxRankSimulator:
    """
    A Python implementation simulating the MaxRank algorithm.

    This class encapsulates the logic for both solving the Markov Decision Process (MDP)
    to find the spamicity (bias) of each node, and then running a modified PageRank
    on the resulting "cleaned" graph to get the final MaxRank scores.
    """

    def __init__(self, links_df, trusted_domains, spam_domains, cost_spam=10.0, cost_link_removal=0.1, gamma=0.85):
        """
        Initializes the MaxRank simulator with the graph and seed sets.

        Args:
            links_df (list of tuples): A list representing the links, e.g., [('source1', 'dest1'), ('source1', 'dest2')].
            trusted_domains (set): A set of known trusted domain names.
            spam_domains (set): A set of known spam domain names.
            cost_spam (float): The cost incurred for visiting a known spam domain.
            cost_link_removal (float): The cost for removing a single outgoing link from consideration.
            gamma (float): The discount factor for the MDP's value iteration.
        """
        self.trusted_domains = trusted_domains
        self.spam_domains = spam_domains
        self.cost_spam = cost_spam
        self.cost_link_removal = cost_link_removal
        self.gamma = gamma

        self._build_graph(links_df)

    def _build_graph(self, links_df):
        """Builds the graph structure from the link data."""
        self.nodes = set()
        self.adj = defaultdict(list)
        self.rev_adj = defaultdict(list)

        for source, dest in links_df:
            self.nodes.add(source)
            self.nodes.add(dest)
            if dest not in self.adj[source]:
                self.adj[source].append(dest)
            if source not in self.rev_adj[dest]:
                self.rev_adj[dest].append(source)

        self.nodes = sorted(list(self.nodes))
        self.node_to_idx = {node: i for i, node in enumerate(self.nodes)}
        self.idx_to_node = {i: node for i, node in enumerate(self.nodes)}
        self.num_nodes = len(self.nodes)

    def _get_actions(self, node):
        """Generates all possible actions for a node (all subsets of its out-links)."""
        out_links = self.adj.get(node, [])
        # An action is a non-empty subset of the outgoing links to keep.
        return chain.from_iterable(combinations(out_links, r) for r in range(1, len(out_links) + 1))

    def run_mdp_solver(self, max_iterations=100, tolerance=1e-6):
        """
        Solves the MDP using value iteration to compute the bias vector (spamicity).
        This simulates the iterative MapReduce jobs.
        """
        # Initialize bias vector h
        h = np.zeros(self.num_nodes)

        print("Starting MDP solver (Value Iteration)...")
        for i in range(max_iterations):
            h_old = h.copy()
            delta = 0

            # This inner loop simulates a single MapReduce job
            for node_idx in range(self.num_nodes):
                node = self.idx_to_node[node_idx]

                # Seed nodes have fixed costs and their bias doesn't change
                if node in self.spam_domains:
                    h[node_idx] = self.cost_spam
                    continue
                if node in self.trusted_domains:
                    h[node_idx] = 0.0
                    continue

                # --- Bellman Update ---
                # For unknown nodes, find the action that minimizes the expected cost.
                actions = list(self._get_actions(node))
                if not actions:
                    # Node is a sink, no actions to take. Cost is 0.
                    h[node_idx] = 0.0
                    continue

                min_action_cost = float('inf')

                for action in actions:
                    # Cost of this action = cost of removing links
                    num_removed_links = len(
                        self.adj.get(node, [])) - len(action)
                    action_cost = num_removed_links * self.cost_link_removal

                    # Expected future cost = average bias of resulting states
                    expected_future_cost = 0
                    for dest_node in action:
                        dest_idx = self.node_to_idx[dest_node]
                        expected_future_cost += h_old[dest_idx]

                    if action:
                        expected_future_cost /= len(action)

                    total_cost = action_cost + self.gamma * expected_future_cost
                    min_action_cost = min(min_action_cost, total_cost)

                h[node_idx] = min_action_cost

            # Check for convergence
            delta = np.max(np.abs(h - h_old))
            print(
                f"Iteration {i+1}/{max_iterations}, Change (Delta): {delta:.6f}")
            if delta < tolerance:
                print(f"Converged after {i+1} iterations.")
                break

        self.bias_vector = h
        return self.bias_vector

    def _derive_optimal_policy(self):
        """
        Determines the optimal policy (which links to keep) for each node
        based on the converged bias vector.
        """
        optimal_policy = {}
        h = self.bias_vector

        for node_idx in range(self.num_nodes):
            node = self.idx_to_node[node_idx]

            if node in self.spam_domains or node in self.trusted_domains:
                optimal_policy[node] = self.adj.get(node, [])
                continue

            actions = list(self._get_actions(node))
            if not actions:
                optimal_policy[node] = []
                continue

            best_action = None
            min_action_cost = float('inf')

            for action in actions:
                num_removed_links = len(self.adj.get(node, [])) - len(action)
                action_cost = num_removed_links * self.cost_link_removal

                expected_future_cost = 0
                for dest_node in action:
                    dest_idx = self.node_to_idx[dest_node]
                    expected_future_cost += h[dest_idx]

                if action:
                    expected_future_cost /= len(action)

                total_cost = action_cost + self.gamma * expected_future_cost
                if total_cost < min_action_cost:
                    min_action_cost = total_cost
                    best_action = action

            optimal_policy[node] = list(best_action) if best_action else []

        self.optimal_policy = optimal_policy
        return optimal_policy

    def run_pagerank_on_optimal_graph(self, alpha=0.85, max_iter=100, tolerance=1e-6):
        """
        Runs a standard PageRank algorithm on the "cleaned" graph defined by the
        optimal policy.
        """
        if not hasattr(self, 'optimal_policy'):
            self._derive_optimal_policy()

        print("\nRunning PageRank on the optimal graph...")

        # Initialize PageRank scores
        pr = np.ones(self.num_nodes) / self.num_nodes

        # Handle dangling nodes in the new optimal graph
        dangling_nodes_mask = np.array([len(self.optimal_policy.get(
            self.idx_to_node[i], [])) == 0 for i in range(self.num_nodes)])

        for i in range(max_iter):
            pr_old = pr.copy()
            new_pr = np.zeros(self.num_nodes)

            # Calculate the contribution from dangling nodes
            dangling_sum = np.sum(pr_old[dangling_nodes_mask])

            # Distribute PageRank
            for node_idx in range(self.num_nodes):
                node = self.idx_to_node[node_idx]
                # Use the optimal policy graph, not the original graph
                out_links = self.optimal_policy.get(node, [])
                if out_links:
                    shared_pr = pr_old[node_idx] / len(out_links)
                    for link in out_links:
                        link_idx = self.node_to_idx[link]
                        new_pr[link_idx] += shared_pr

            # Apply the PageRank formula
            pr = (1 - alpha) / self.num_nodes + alpha * \
                (new_pr + dangling_sum / self.num_nodes)

            # Check for convergence
            delta = np.sum(np.abs(pr - pr_old))
            if delta < tolerance:
                print(f"PageRank converged after {i+1} iterations.")
                break

        self.maxrank_vector = pr
        return self.maxrank_vector

    def run(self, mdp_iterations=20, pagerank_iterations=100):
        """
        Executes the full MaxRank pipeline.
        """
        # 1. Solve the MDP to get the bias vector (spamicity)
        self.run_mdp_solver(max_iterations=mdp_iterations)

        # 2. Calculate the final MaxRank scores on the optimized graph
        self.run_pagerank_on_optimal_graph(max_iter=pagerank_iterations)

        # 3. Present results
        print("\n--- MaxRank Results ---")
        results = []
        for i in range(self.num_nodes):
            node = self.idx_to_node[i]
            node_type = (
                "Trusted"
                if node in self.trusted_domains
                else "Spam" if node in self.spam_domains
                else "Unknown"
            )
            results.append({
                "Domain": node,
                "Type": node_type,
                "Spamicity (Bias)": self.bias_vector[i],
                "MaxRank Score": self.maxrank_vector[i]
            })

        # Sort by MaxRank score for final ranking
        results.sort(key=lambda x: x['MaxRank Score'], reverse=True)

        print(
            f"{'Rank':<5} {'Domain':<20} {'Type':<10} "
            f"{'Spamicity (Bias)':<20} {'MaxRank Score':<20}"
        )
        print("-" * 85)
        for rank, res in enumerate(results, 1):
            print(
                f"{rank:<5} {res['Domain']:<20} {res['Type']:<10} "
                f"{res['Spamicity (Bias)']:<20.4f} {res['MaxRank Score']:<20.4f}"
            )

        return results


if __name__ == '__main__':
    # --- Sample Dataset ---
    # A simple graph with a trusted source, a spam source, and some unknown domains.
    # trusted.com -> good-site.com -> another-good-site.com
    # spam.com -> spam-link-farm.com -> target-site.com
    # good-site.com also links to target-site.com

    links = [
        ('trusted.com', 'good-site.com'),
        ('good-site.com', 'another-good-site.com'),
        # A good site linking to a potentially mixed-signal site
        ('good-site.com', 'target-site.com'),
        ('spam.com', 'spam-link-farm.com'),
        ('spam-link-farm.com', 'spam.com'),  # Link farm behavior
        ('spam-link-farm.com', 'target-site.com'),
        ('another-good-site.com', 'final-good-site.com')
    ]

    trusted = {'trusted.com'}
    spam = {'spam.com'}

    # --- Run the Algorithm ---
    # Parameters can be tuned. Higher cost_spam makes the algorithm more aggressive in avoiding spam.
    maxrank = MaxRankSimulator(
        links, trusted, spam, cost_spam=10.0, cost_link_removal=0.1)

    # The number of iterations can be adjusted. Fewer are needed for small graphs.
    final_ranks = maxrank.run(mdp_iterations=15, pagerank_iterations=50)
