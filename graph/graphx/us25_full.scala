// ST-25-05. Run all three GraphX algorithms in one Spark 3.5.7 shell.
// Pass US25_FULL=1 before loading the three algorithm definitions.
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{asc, col, count, countDistinct, desc, min, sum}

object US25Full {
  private val defaultRoot = "s3a://lake/gold/graph_metrics/graphx"
  private val expectedVertices = 20317L
  private val expectedEdges = 37950L

  private def checkSaved(rows: DataFrame, path: String, existing: Boolean): Unit = {
    val table = rows.sparkSession.read.parquet(path)
    require(table.dtypes.toMap == rows.dtypes.toMap, s"Schema mismatch at $path")
    val saved = table.select(rows.columns.map(col): _*)
    if (existing && rows.columns.contains("pagerank")) {
      // Partition order may change the last bits of a distributed Double sum.
      // Compare every non-score column exactly, and enforce a bijection.
      val keys = rows.columns.filterNot(_ == "pagerank").toSeq
      val pairs = rows.withColumnRenamed("pagerank", "new_score")
        .join(saved.withColumnRenamed("pagerank", "old_score"), keys, "full_outer")
      val delta = pairs.selectExpr("abs(new_score - old_score) AS diff")
      val stats = delta.selectExpr("count(*)", "count(diff)", "max(diff)").head()
      require(stats.getLong(0) == expectedVertices && stats.getLong(1) == expectedVertices,
        s"PageRank keys or parameters differ at $path")
      val maxDiff = stats.getDouble(2)
      println(s"Existing PageRank | maximum absolute difference=$maxDiff")
      require(maxDiff <= 1e-10, s"PageRank score mismatch at $path")
    } else {
      require(rows.exceptAll(saved).take(1).isEmpty && saved.exceptAll(rows).take(1).isEmpty,
        s"Content mismatch at $path. Existing data was not replaced.")
    }
  }

  def run(spark: SparkSession, graph: US25Loader.TxGraph): Unit = {
    val sc = spark.sparkContext
    require(sys.env.get("US25_FULL").contains("1") && sys.env.get("US25_SOURCE").contains("parquet"),
      "The full run requires the US-23 Parquet graph")
    val root = sys.env.getOrElse("US25_GOLD_ROOT", defaultRoot).stripSuffix("/")
    require(root == defaultRoot || root.startsWith("file:///"), "Unexpected output root")
    val hold = sys.env.getOrElse("US25_UI_SECONDS", "0").toInt
    require(hold >= 0 && hold <= 900)
    val tol = sys.env.getOrElse("US25_TOLERANCE", "0.0001").toDouble
    val n = graph.numVertices
    val m = graph.numEdges
    require(n == expectedVertices && m == expectedEdges, s"Unexpected US-23 graph: n=$n m=$m")
    val cached = scala.collection.mutable.ArrayBuffer.empty[DataFrame]
    def stage(name: String)(compute: => DataFrame): DataFrame = {
      sc.setJobGroup("us25-" + name, "US-25 | " + name)
      println("US-25 computing " + name)
      val rows = compute.cache()
      cached += rows
      val stats = rows.agg(count("*"), countDistinct("vid"), countDistinct("id")).head()
      require((0 until 3).forall(i => stats.getLong(i) == n), s"Invalid vertex coverage for $name")
      rows
    }
    try {
      val d = stage("degrees")(US25Degrees.compute(spark, graph))
      val totals = d.agg(sum("in_degree"), sum("out_degree"), sum("degree")).head()
      require(totals.getLong(0) == m && totals.getLong(1) == m && totals.getLong(2) == 2L * m,
        "Incorrect degree sums")
      require(d.filter("degree <> in_degree + out_degree").take(1).isEmpty, "Invalid degree")

      val c = stage("components")(US25Components.compute(spark, graph))
      val groups = c.groupBy("component_id").agg(count("*").as("size"), min("vid").as("smallest"),
        min("component_size").as("lo"), org.apache.spark.sql.functions.max("component_size").as("hi"))
      require(groups.filter("component_id <> smallest OR size <> lo OR size <> hi").take(1).isEmpty,
        "Invalid component id or size")
      val sizes = groups.orderBy(desc("size"), asc("component_id")).select("size").as[Long](
        org.apache.spark.sql.Encoders.scalaLong).collect()

      val p = stage("pagerank")(US25PageRank.compute(spark, graph, tol))
      val rankSum = p.agg(sum("pagerank")).head().getDouble(0)
      require(math.abs(rankSum - n) <= 1e-8 * n &&
        p.filter("pagerank IS NULL OR isnan(pagerank) OR pagerank <= 0").take(1).isEmpty,
        "Invalid PageRank values")
      val iterations = p.select("iterations").head().getInt(0)

      sc.setJobGroup("us25-gold", "US-25 | Gold Parquet validation")
      val tables = Seq(("degrees", d), ("components", c), ("pagerank", p))
      // Check every existing table before creating any new table.
      val (existing, missing) = tables.partition { case (name, _) =>
        val path = new Path(root + "/" + name)
        path.getFileSystem(sc.hadoopConfiguration).exists(path)
      }
      existing.foreach { case (name, rows) => checkSaved(rows, root + "/" + name, existing = true) }
      missing.foreach { case (name, rows) =>
        val path = root + "/" + name
        rows.write.mode("errorifexists").parquet(path)
        checkSaved(rows, path, existing = false)
      }

      val degrees = US25Degrees.ranked(d).select("id", "degree").take(5)
        .map(r => r.getString(0) + "=" + r.getInt(1)).mkString("  ")
      val ranks = US25PageRank.ranked(p).select("id", "pagerank").take(5)
        .map(r => r.getString(0) + "=" + java.lang.String.format(java.util.Locale.ROOT,
          "%.6f", Double.box(r.getDouble(1)))).mkString("  ")
      println("===== ST-25-05 | GRAPHX FULL =====")
      println(s"Spark ${spark.version} | master=${sc.master}")
      println("Application: " + sc.applicationId)
      println(s"Vertices=$n | Edges=$m | Sum of degrees=${totals.getLong(2)}")
      println("Top degrees: " + degrees)
      println(s"Components=${sizes.length} | Largest sizes=" + sizes.take(6).mkString(", "))
      println(s"PageRank tolerance=$tol | Iterations=$iterations")
      println("Top PageRank: " + ranks)
      println("Gold: " + root + "/")
      println(s"Parquet read-back: 3/3 OK | Created=${missing.size} | Reused=${existing.size}")
      println("US-25 FULL VALIDATION OK")
    } finally {
      cached.foreach(_.unpersist())
      sc.clearJobGroup()
    }
    if (hold > 0) {
      println(s"Spark UI: http://127.0.0.1:4050/jobs/ | capture window: $hold seconds")
      Thread.sleep(hold.toLong * 1000L)
    }
  }
}

US25Full.run(spark, us25Graph)
