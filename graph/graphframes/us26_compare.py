"""ST-26-04: equivalence of the GraphFrames and GraphX exports and timing summary.

Rules
-----
* degrees: in_degree, out_degree and degree are equal for every vertex.
* components: component_id (smallest vid of the component) is equal for every
  vertex, so both engines produce the same partition of the vertices.
* pagerank: the largest absolute score difference is at most
  ``PAGERANK_MAX_DIFF`` and the ``TOP_K`` first vertices are the same, in the
  same order (score descending, then id).
* every comparison covers exactly the same vertex set (id, vid, vertex_type).

All functions take DataFrames, so they run on the MinIO exports and in tests.
"""

import statistics
from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

from graph.graphframes.us26_subgraph import ALGORITHMS


PAGERANK_MAX_DIFF = 1e-6
TOP_K = 10
KEYS = ["id", "vid", "vertex_type"]
EXACT_COLUMNS = {
    "degrees": ["in_degree", "out_degree", "degree"],
    "components": ["component_id", "component_size"],
}


@dataclass(frozen=True)
class Check:
    algorithm: str
    vertices: int
    mismatches: int
    detail: str

    @property
    def ok(self) -> bool:
        return self.mismatches == 0


def _paired(left: DataFrame, right: DataFrame, columns) -> DataFrame:
    """Full outer join on the vertex keys; a missing side shows up as nulls."""
    l = left.select(*KEYS, *[F.col(c).alias("l_" + c) for c in columns])
    r = right.select(*KEYS, *[F.col(c).alias("r_" + c) for c in columns])
    return l.join(r, KEYS, "full_outer")


def compare_exact(algorithm: str, graphframes: DataFrame, graphx: DataFrame) -> Check:
    columns = EXACT_COLUMNS[algorithm]
    pairs = _paired(graphframes, graphx, columns)
    differs = None
    for c in columns:
        clause = ~F.col("l_" + c).eqNullSafe(F.col("r_" + c))
        differs = clause if differs is None else differs | clause
    vertices = pairs.count()
    mismatches = pairs.filter(differs).count()
    if algorithm == "components":
        groups = graphx.select("component_id").distinct().count()
        detail = f"same partition: {groups} components" if not mismatches else "partitions differ"
    else:
        detail = "identical degrees" if not mismatches else "degrees differ"
    return Check(algorithm, vertices, mismatches, detail)


def _top(frame: DataFrame, k: int):
    return [r.id for r in frame.orderBy(F.desc("pagerank"), F.asc("id")).limit(k).collect()]


def compare_pagerank(
        graphframes: DataFrame,
        graphx: DataFrame,
        max_diff: float = PAGERANK_MAX_DIFF,
        top_k: int = TOP_K,
) -> Check:
    pairs = _paired(graphframes, graphx, ["pagerank"])
    stats = pairs.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("l_pagerank").isNull() | F.col("r_pagerank").isNull(), 1)
              .otherwise(0)).alias("missing"),
        F.max(F.abs(F.col("l_pagerank") - F.col("r_pagerank"))).alias("diff"),
        F.sum(F.when(F.abs(F.col("l_pagerank") - F.col("r_pagerank")) > max_diff, 1)
              .otherwise(0)).alias("beyond"),
    ).first()
    same_top = _top(graphframes, top_k) == _top(graphx, top_k)
    mismatches = int(stats.missing or 0) + int(stats.beyond or 0) + (0 if same_top else 1)
    diff = stats.diff if stats.diff is not None else float("nan")
    detail = (f"max |diff|={diff:.3e} (limit {max_diff:.0e}), "
              f"top {top_k} {'identical' if same_top else 'DIFFERENT'}")
    return Check("pagerank", stats.n, mismatches, detail)


def compare_all(exports: dict) -> list:
    """exports[engine][algorithm] -> DataFrame, for engine in graphframes / graphx."""
    checks = []
    for algorithm in ALGORITHMS:
        gf, gx = exports["graphframes"][algorithm], exports["graphx"][algorithm]
        if algorithm == "pagerank":
            checks.append(compare_pagerank(gf, gx))
        else:
            checks.append(compare_exact(algorithm, gf, gx))
    return checks


def timing_summary(timings: DataFrame) -> list:
    """Median, min and max per algorithm and engine, with the GraphFrames / GraphX ratio."""
    runs = {}
    for row in timings.select("engine", "algorithm", "seconds").collect():
        runs.setdefault((row.algorithm, row.engine), []).append(row.seconds)
    summary = []
    for algorithm in ALGORITHMS:
        gf, gx = runs.get((algorithm, "graphframes")), runs.get((algorithm, "graphx"))
        if not gf or not gx:
            raise ValueError(f"Missing timings for {algorithm}")
        summary.append({
            "algorithm": algorithm,
            "graphframes_median": statistics.median(gf),
            "graphx_median": statistics.median(gx),
            "graphframes_runs": len(gf),
            "graphx_runs": len(gx),
            "ratio": statistics.median(gf) / statistics.median(gx),
        })
    return summary


def format_summary(summary: list) -> str:
    lines = [
        f"{'Algorithm':<12} | {'GraphFrames (s)':>15} | {'GraphX (s)':>10} | {'GF / GX':>7} | Runs",
        "-" * 64,
    ]
    for row in summary:
        lines.append(
            f"{row['algorithm']:<12} | {row['graphframes_median']:>15.3f} | "
            f"{row['graphx_median']:>10.3f} | {row['ratio']:>6.2f}x | "
            f"{row['graphframes_runs']}+{row['graphx_runs']}"
        )
    return "\n".join(lines)
