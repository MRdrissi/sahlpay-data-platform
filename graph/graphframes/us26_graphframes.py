"""ST-26-02: GraphFrames degrees, connected components and PageRank for US-26.

Each ``*_rows`` function returns the materialised result (a list of Rows), so
the measured function ends with a Spark action (US-13 rule 5). Outputs follow
``RESULT_COLUMNS`` of ``us26_subgraph`` so that GraphX (ST-26-03) writes the
same tables. The protocol itself is described in ``us26_subgraph``.
"""

from graphframes import GraphFrame
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

from graph.graphframes.us24_degrees import compute_degrees
from graph.graphframes.us26_subgraph import (
    PAGERANK_TOLERANCE, REPETITIONS, RESULT_COLUMNS, WARMUP_RUNS,
)
from spark.batch.us13_benchmark import BenchmarkResult, run_benchmark


ENGINE = "graphframes"
RESET_PROBABILITY = 0.15
CHECKPOINT_INTERVAL = 2
CHECKPOINT_DIR = "s3a://lake/_checkpoints/us26/graphframes-components/"

_KEYS = [
    StructField("id", StringType(), False),
    StructField("vid", LongType(), False),
    StructField("vertex_type", StringType(), False),
]
RESULT_SCHEMAS = {
    "degrees": StructType(_KEYS + [
        StructField("in_degree", LongType(), False),
        StructField("out_degree", LongType(), False),
        StructField("degree", LongType(), False),
    ]),
    "components": StructType(_KEYS + [
        StructField("component_id", LongType(), False),
        StructField("component_size", LongType(), False),
    ]),
    "pagerank": StructType(_KEYS + [StructField("pagerank", DoubleType(), False)]),
}
TIMING_SCHEMA = StructType([
    StructField("engine", StringType(), False),
    StructField("algorithm", StringType(), False),
    StructField("repetition", IntegerType(), False),
    StructField("seconds", DoubleType(), False),
    StructField("vertices", LongType(), False),
    StructField("edges", LongType(), False),
    StructField("application_id", StringType(), False),
])

assert all(tuple(s.fieldNames()) == RESULT_COLUMNS[a] for a, s in RESULT_SCHEMAS.items())


def configure_checkpoint(spark: SparkSession, path: str = CHECKPOINT_DIR) -> str:
    """connectedComponents cuts the lineage every CHECKPOINT_INTERVAL rounds.

    On a cluster the directory must be shared by every executor, hence MinIO.
    """
    spark.sparkContext.setCheckpointDir(path)
    return spark.sparkContext.getCheckpointDir()


def _typed(frame: DataFrame, algorithm: str) -> DataFrame:
    schema = RESULT_SCHEMAS[algorithm]
    return frame.select(*[F.col(f.name).cast(f.dataType) for f in schema])


def degrees_frame(graph: GraphFrame) -> DataFrame:
    """Degrees over all relations, isolated vertices included (ST-24-01)."""
    return _typed(compute_degrees(graph), "degrees")


def normalise_components(labelled: DataFrame) -> DataFrame:
    """Replace the engine label by the smallest vid of each component (GraphX rule)."""
    group = Window.partitionBy("component")
    return _typed(
        labelled
        .withColumn("component_id", F.min("vid").over(group))
        .withColumn("component_size", F.count(F.lit(1)).over(group)),
        "components",
    )


def components_frame(graph: GraphFrame) -> DataFrame:
    if graph.vertices.sparkSession.sparkContext.getCheckpointDir() is None:
        raise RuntimeError("Call configure_checkpoint() before connectedComponents")
    labelled = graph.connectedComponents(
        algorithm="graphframes", checkpointInterval=CHECKPOINT_INTERVAL,
    )
    return normalise_components(labelled)


def pagerank_frame(graph: GraphFrame, tol: float = PAGERANK_TOLERANCE) -> DataFrame:
    """Unweighted PageRank until convergence; scores sum to the vertex count."""
    if not 0 < tol < RESET_PROBABILITY:
        raise ValueError("Use 0 < tol < 0.15, as in US-25")
    ranked = graph.pageRank(resetProbability=RESET_PROBABILITY, tol=tol)
    return _typed(ranked.vertices, "pagerank")


ALGORITHM_FRAMES = {
    "degrees": degrees_frame,
    "components": components_frame,
    "pagerank": pagerank_frame,
}


def measure(
        graph: GraphFrame,
        algorithm: str,
        warmup: int = WARMUP_RUNS,
        repetitions: int = REPETITIONS,
) -> BenchmarkResult:
    """US-13 run_benchmark: warm-up, timed repetitions ending with collect()."""
    build = ALGORITHM_FRAMES[algorithm]
    return run_benchmark(
        f"{ENGINE}.{algorithm}", lambda: build(graph).collect(), warmup, repetitions,
    )


def result_frame(spark: SparkSession, algorithm: str, rows) -> DataFrame:
    """Rows of the last measured run, with the common export schema."""
    return spark.createDataFrame(rows, RESULT_SCHEMAS[algorithm])


def timing_frame(spark: SparkSession, results, vertices: int, edges: int) -> DataFrame:
    """One row per measured repetition and algorithm."""
    app = spark.sparkContext.applicationId
    rows = [
        (ENGINE, result.name.split(".", 1)[1], index, float(seconds), vertices, edges, app)
        for result in results
        for index, seconds in enumerate(result.timings, start=1)
    ]
    return spark.createDataFrame(rows, TIMING_SCHEMA)
