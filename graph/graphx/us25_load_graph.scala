// ST-25-01 | spark-shell -i graph/graphx/us25_load_graph.scala
// The resulting us25Graph is available to subsequent scripts in the same shell.
import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, count, countDistinct}

object US25Loader {
  type VertexAttr = (String, String)             // id, vertex_type
  type EdgeAttr = (String, Long, BigDecimal)    // relation, tx_count, total_mad
  type TxGraph = Graph[VertexAttr, EdgeAttr]

  private val vertexDDL = "id STRING, vid BIGINT, vertex_type STRING"
  private val edgeDDL = "src STRING, dst STRING, src_vid BIGINT, dst_vid BIGINT, " +
    "relation STRING, tx_count BIGINT, total_mad DECIMAL(28,2)"

  // Only the driver has the fixture mount. Send this small input to Spark
  // as strings. The full Parquet graph is read directly by the executors.
  private def fixture(spark: SparkSession, path: String, ddl: String): DataFrame = {
    import spark.implicits._
    val file = scala.io.Source.fromFile(path, "UTF-8")
    val lines = try {
      if (path.endsWith(".jsonl")) file.getLines().toVector else Vector(file.mkString)
    } finally file.close()
    spark.read.schema(ddl).option("mode", "FAILFAST").json(lines.toDS())
  }

  def build(vertices: DataFrame, edges: DataFrame): TxGraph = {
    val v = vertices.select("vid", "id", "vertex_type")
    val e = edges.select("src", "dst", "src_vid", "dst_vid", "relation", "tx_count", "total_mad")
    val stats = v.agg(count("*"), countDistinct("id"), countDistinct("vid"), count("vertex_type")).head()
    val n = stats.getLong(0)
    require((1 to 3).forall(i => stats.getLong(i) == n), "Null vertex attribute or duplicate id/vid")

    // GraphX can create missing vertices automatically. Reject unknown or
    // mismatched endpoint pairs before construction, including null keys.
    val endpoints = e.select(col("src_vid").as("vid"), col("src").as("id"))
      .union(e.select("dst_vid", "dst"))
    require(endpoints.join(v, Seq("vid", "id"), "left_anti").take(1).isEmpty,
      "Edge endpoint does not match the US-23 vertex contract")

    val nodes = v.rdd.map { r =>
      (r.getLong(0): VertexId) -> (r.getString(1), r.getString(2))
    }
    val links = e.rdd.map { r =>
      require(!r.anyNull, "Null edge attribute")
      Edge(r.getLong(2), r.getLong(3), (r.getString(4), r.getLong(5), BigDecimal(r.getDecimal(6))))
    }
    Graph(nodes, links)
  }

  def load(spark: SparkSession, source: String, path: String): TxGraph = {
    val root = path.stripSuffix("/")
    require(root.nonEmpty, "Missing graph path")
    val (vertices, edges) = source match {
      case "fixture" =>
        (fixture(spark, root + "/vertices.jsonl", vertexDDL),
         fixture(spark, root + "/edges.jsonl", edgeDDL))
      case "parquet" =>
        if (root.startsWith("s3a://")) {
          val conf = spark.sparkContext.hadoopConfiguration
          sys.env.get("MINIO_ROOT_USER").foreach(key => conf.set("fs.s3a.access.key", key))
          sys.env.get("MINIO_ROOT_PASSWORD").foreach(key => conf.set("fs.s3a.secret.key", key))
        }
        (spark.read.parquet(root + "/vertices"), spark.read.parquet(root + "/edges"))
      case other => throw new IllegalArgumentException("Unknown US25_SOURCE: " + other)
    }
    val graph = build(vertices, edges).cache()
    val nv = graph.numVertices
    val ne = graph.numEdges
    if (source == "fixture") {
      val expected = fixture(spark, root + "/expected_metrics.json",
        "vertex_count BIGINT, edge_count BIGINT")
      val row = expected.head()
      require(nv == row.getLong(0) && ne == row.getLong(1),
        s"Fixture counts differ from expected_metrics.json: vertices=$nv edges=$ne")
    } else {
      require(nv == vertices.count() && ne == edges.count(), "Parquet/GraphX count mismatch")
    }
    println("===== ST-25-01 | GRAPHX =====")
    println(s"Spark ${spark.version} | master=${spark.sparkContext.master}")
    println("Application: " + spark.sparkContext.applicationId)
    println(s"Source: $source | $root")
    println(s"numVertices=$nv | numEdges=$ne")
    println("US-25 LOAD OK")
    graph
  }

  def run(spark: SparkSession): TxGraph = {
    val mode = sys.env.getOrElse("US25_SOURCE", "fixture")
    val defaultPath = if (mode == "fixture") "graph/fixtures/us23" else "s3a://lake/silver/graph/"
    load(spark, mode, sys.env.getOrElse("US25_GRAPH_PATH", defaultPath))
  }
}

val us25Graph: US25Loader.TxGraph = US25Loader.run(spark)
