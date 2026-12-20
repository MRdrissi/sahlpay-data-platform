// ST-25-02. Load us25_load_graph.scala first in the same spark-shell.
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{asc, col, count, countDistinct, desc, sum}

object US25Degrees {
  def compute(spark: SparkSession, graph: US25Loader.TxGraph): DataFrame = {
    import spark.implicits._
    // GraphX leaves out zero-degree entries. Keep the full vertex set.
    graph.vertices.leftOuterJoin(graph.inDegrees)
      .leftOuterJoin(graph.outDegrees)
      .leftOuterJoin(graph.degrees)
      .map { case (vid, ((((id, kind), in), out), total)) =>
        (id, vid, kind, in.getOrElse(0), out.getOrElse(0), total.getOrElse(0))
      }.toDF("id", "vid", "vertex_type", "in_degree", "out_degree", "degree")
  }

  def ranked(rows: DataFrame, metric: String = "degree"): DataFrame = {
    require(Set("in_degree", "out_degree", "degree").contains(metric), "Invalid degree metric")
    rows.orderBy(desc(metric), asc("id"))
  }

  private def sameRows(left: DataFrame, right: DataFrame, message: String): Unit = {
    require(left.exceptAll(right).take(1).isEmpty &&
      right.exceptAll(left).take(1).isEmpty, message)
  }

  private def checkFixture(spark: SparkSession, rows: DataFrame): Unit = {
    import spark.implicits._
    val base = sys.env.getOrElse("US25_GRAPH_PATH", "graph/fixtures/us23").stripSuffix("/")
    val file = scala.io.Source.fromFile(base + "/expected_metrics.json", "UTF-8")
    val json = try file.mkString finally file.close()
    val expected = spark.read.option("mode", "FAILFAST")
      .schema("degrees MAP<STRING, STRUCT<in_degree: INT, out_degree: INT, degree: INT>>")
      .json(Seq(json).toDS())
      .selectExpr("explode(degrees) AS (id, metrics)")
      .select("id", "metrics.*")
    sameRows(rows.select("id", "in_degree", "out_degree", "degree"),
      expected, "Degree mismatch against the US-23 fixture")
  }

  def run(spark: SparkSession, graph: US25Loader.TxGraph): Unit = {
    val fixture = sys.env.getOrElse("US25_SOURCE", "fixture") == "fixture"
    val target = sys.env.getOrElse("US25_DEGREES_PATH",
      if (fixture) "s3a://lake/_tests/us25/degrees/" else "s3a://lake/gold/graph_metrics/graphx/degrees/")
    val testPath = "s3a://lake/_tests/us25/degrees/"
    if (target.startsWith("s3a://")) {
      val conf = spark.sparkContext.hadoopConfiguration
      sys.env.get("MINIO_ROOT_USER").foreach(key => conf.set("fs.s3a.access.key", key))
      sys.env.get("MINIO_ROOT_PASSWORD").foreach(key => conf.set("fs.s3a.secret.key", key))
    }

    val rows = compute(spark, graph).cache()
    try {
      val summary = rows.agg(count("*"), countDistinct("id"), countDistinct("vid"),
        sum("in_degree"), sum("out_degree"), sum("degree")).head()
      val n = summary.getLong(0)
      val m = graph.numEdges
      require(n > 0 && n == graph.numVertices && summary.getLong(1) == n && summary.getLong(2) == n,
        "Missing or duplicate vertex")
      require(summary.getLong(3) == m && summary.getLong(4) == m && summary.getLong(5) == 2L * m,
        "Degree sums do not match the number of directed edges")
      require(rows.filter(col("in_degree") + col("out_degree") =!= col("degree")).take(1).isEmpty,
        "Inconsistent degree for a vertex")
      if (fixture) checkFixture(spark, rows)

      // Only the dedicated fixture directory may be refreshed.
      val mode = if (fixture && target == testPath) "overwrite" else "errorifexists"
      rows.write.mode(mode).parquet(target)
      val saved = spark.read.parquet(target).select(rows.columns.map(col): _*)
      require(saved.dtypes.sameElements(rows.dtypes), "Parquet schema mismatch")
      sameRows(rows, saved, "Parquet content mismatch")

      println("===== ST-25-02 | GRAPHX DEGREES =====")
      println(s"Spark ${spark.version} | master=${spark.sparkContext.master}")
      println("Application: " + spark.sparkContext.applicationId)
      println(s"Vertices=$n | Edges=$m | sum(in)=$m | sum(out)=$m | sum(degree)=${2L * m}")
      if (fixture) println(s"US-23 expected degrees: $n/$n OK")
      ranked(saved).select("id", "vertex_type", "in_degree", "out_degree", "degree").show(5, false)
      println(s"Parquet read-back OK | $target")
      println("US-25 DEGREES OK")
    } finally rows.unpersist()
  }
}

if (!sys.env.get("US25_FULL").contains("1")) US25Degrees.run(spark, us25Graph)
