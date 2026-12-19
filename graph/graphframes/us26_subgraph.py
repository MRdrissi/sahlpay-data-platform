"""ST-26-01: deterministic common subgraph and measurement protocol for US-26.

Extraction
----------
GraphFrames and GraphX are compared on the same subgraph of the US-23 graph:

1. Core: the suspect vertices ``SEED_IDS`` and their neighbourhood at ``HOPS``
   hops. Edge direction is ignored while expanding.
2. Fixed sample: the wallets with ``pmod(vid, SAMPLE_MODULO) == 0`` and their
   direct neighbours. ``vid`` is already derived from SHA-256, so this sample is
   spread over the graph and identical at every run. No random ``sample()``.
3. Induced subgraph: every edge whose two endpoints are kept. Vertex and edge
   rows keep the US-23 contract columns, so the GraphX loader of US-25 reads the
   published Parquet unchanged.

A missing seed raises an error. The subgraph is identified by its
fingerprint: counts plus SHA-256 of the sorted vertex ids and of the sorted
``src|dst|relation`` keys. The same Spark SQL functions exist in Scala
(``graph/graphx/us26_fingerprint.scala``), so both languages must print the
same fingerprint line for the same Parquet.

Measurement protocol (US-13, ``spark/batch/us13_benchmark.py``)
---------------------------------------------------------------
1. Same input: the published subgraph, read from ``SUBGRAPH_ROOT``.
2. Same algorithms: degrees, connected components and PageRank, with the same
   PageRank tolerance (``PAGERANK_TOLERANCE``).
3. Same resources: ``BENCHMARK_RESOURCES`` (4 cores, 1g per executor).
4. Same cache policy: vertices and edges cached and counted before timing.
5. ``WARMUP_RUNS`` unmeasured run(s), then ``REPETITIONS`` timed runs ending
   with a Spark action. The reported statistic is the median.
"""

from pyspark.sql import DataFrame, functions as F

from graph.graphframes.graph_contract import EDGE_SCHEMA, VERTEX_SCHEMA, WALLET
from spark.batch.us13_benchmark import BENCHMARK_RESOURCES, REPETITIONS, WARMUP_RUNS


SEED_IDS = ("D-FRAUD-SHARED-000", "W-88101", "W-88102", "W-88103", "W-88999")
HOPS = 2
SAMPLE_MODULO = 10
PAGERANK_TOLERANCE = 0.0001

SUBGRAPH_ROOT = "s3a://lake/gold/graph_comparison/subgraph/"
SUBGRAPH_VERTICES = SUBGRAPH_ROOT + "vertices/"
SUBGRAPH_EDGES = SUBGRAPH_ROOT + "edges/"

VERTEX_COLUMNS = [field.name for field in VERTEX_SCHEMA]
EDGE_COLUMNS = [field.name for field in EDGE_SCHEMA]

__all__ = [
    "BENCHMARK_RESOURCES", "EDGE_COLUMNS", "HOPS", "PAGERANK_TOLERANCE", "REPETITIONS",
    "SAMPLE_MODULO", "SEED_IDS", "SUBGRAPH_EDGES", "SUBGRAPH_ROOT", "SUBGRAPH_VERTICES",
    "VERTEX_COLUMNS", "WARMUP_RUNS", "extract_subgraph", "fingerprint", "fingerprint_line",
    "neighbourhood",
]


def _links(edges: DataFrame) -> DataFrame:
    """Undirected adjacency: one (a, b) row per direction, duplicates removed."""
    forward = edges.select(F.col("src").alias("a"), F.col("dst").alias("b"))
    backward = edges.select(F.col("dst").alias("a"), F.col("src").alias("b"))
    return forward.union(backward).distinct()


def neighbourhood(edges: DataFrame, start: DataFrame, hops: int) -> DataFrame:
    """Ids reachable from ``start`` (one ``id`` column) in at most ``hops`` hops."""
    if hops < 0:
        raise ValueError("hops must be positive or zero")
    links = _links(edges)
    kept = start.select("id").distinct()
    frontier = kept
    for _ in range(hops):
        reached = (
            frontier.join(links, frontier.id == links.a)
            .select(F.col("b").alias("id")).distinct()
        )
        frontier = reached.join(kept, "id", "left_anti")
        kept = kept.union(frontier)
    return kept.distinct()


def extract_subgraph(
        vertices: DataFrame,
        edges: DataFrame,
        seed_ids=SEED_IDS,
        hops: int = HOPS,
        sample_modulo: int = SAMPLE_MODULO,
) -> tuple[DataFrame, DataFrame]:
    """Return the induced subgraph (vertices, edges) with the US-23 columns."""
    if sample_modulo < 1:
        raise ValueError("sample_modulo must be at least 1")
    seeds = list(seed_ids)
    found = {row.id for row in vertices.filter(F.col("id").isin(seeds)).select("id").collect()}
    missing = sorted(set(seeds) - found)
    if missing:
        raise ValueError(f"Seed vertices missing from the graph: {missing}")

    spark = vertices.sparkSession
    seed_frame = spark.createDataFrame([(seed,) for seed in seeds], "id STRING")
    core = neighbourhood(edges, seed_frame, hops)
    sampled = vertices.filter(
        (F.col("vertex_type") == WALLET) & (F.pmod(F.col("vid"), F.lit(sample_modulo)) == 0)
    ).select("id")
    kept = core.union(neighbourhood(edges, sampled, 1)).distinct()

    sub_vertices = vertices.join(kept, "id", "left_semi").select(*VERTEX_COLUMNS)
    sub_edges = (
        edges.join(kept.withColumnRenamed("id", "src"), "src", "left_semi")
        .join(kept.withColumnRenamed("id", "dst"), "dst", "left_semi")
        .select(*EDGE_COLUMNS)
    )
    return sub_vertices, sub_edges


def _sorted_sha(frame: DataFrame, key) -> str:
    """SHA-256 of the sorted keys joined by newlines. Same expression in Scala."""
    return frame.agg(
        F.sha2(F.concat_ws("\n", F.array_sort(F.collect_list(key))), 256).alias("sha")
    ).first().sha


def fingerprint(vertices: DataFrame, edges: DataFrame) -> dict:
    """Counts and hashes that identify a subgraph independently of row order."""
    return {
        "vertices": vertices.count(),
        "edges": edges.count(),
        "vertex_sha": _sorted_sha(vertices, F.col("id")),
        "edge_sha": _sorted_sha(edges, F.concat_ws("|", "src", "dst", "relation")),
    }


def fingerprint_line(values: dict) -> str:
    """Single line printed identically by PySpark and Scala."""
    return (
        f"US-26 FINGERPRINT vertices={values['vertices']} edges={values['edges']} "
        f"vertex_sha={values['vertex_sha']} edge_sha={values['edge_sha']}"
    )
