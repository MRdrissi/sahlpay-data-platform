// ST-25-04. Run after us25_load_graph.scala in the same Spark 3.5.7 shell.
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{asc, col, count, countDistinct, desc, lit, round, sum}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{LoggerConfig, Property}

object US25PageRank {
  private val testPath = "s3a://lake/_tests/us25/pagerank/"
  private val goldPath = "s3a://lake/gold/graph_metrics/graphx/pagerank/"
  private val resetProbability = 0.15

  // GraphOps.pageRank returns only a graph. Spark 3.5.7 Pregel.scala logs
  // one zero-based index on the driver after each completed superstep.
  private def measured[A](body: => A): (A, Int) = synchronized {
    val context = LogManager.getContext(false).asInstanceOf[LoggerContext]
    val config = context.getConfiguration
    val name = "org.apache.spark.graphx.Pregel"
    val previous = Option(config.getLoggers.get(name))
    val owner = Thread.currentThread().getId
    val completed = scala.collection.mutable.ArrayBuffer.empty[Int]
    val pattern = "Pregel finished iteration ([0-9]+)".r
    val counter = new AbstractAppender("US25Counter", null, null, true, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit = {
        if (event.getThreadId == owner) event.getMessage.getFormattedMessage match {
          case pattern(index) => completed += index.toInt
          case _ => ()
        }
      }
    }
    val logger = new LoggerConfig(name, Level.INFO, false)
    counter.start()
    try {
      logger.addAppender(counter, Level.INFO, null)
      config.removeLogger(name)
      config.addLogger(name, logger)
      context.updateLoggers()
      val value = body
      require(completed.nonEmpty && completed.toList == completed.indices.toList,
        "Missing or incomplete Spark 3.5.7 Pregel iteration log")
      (value, completed.size)
    } finally {
      config.removeLogger(name)
      previous.foreach(old => config.addLogger(name, old))
      context.updateLoggers()
      counter.stop()
    }
  }

  def compute(spark: SparkSession, graph: US25Loader.TxGraph, tol: Double): DataFrame = {
    import spark.implicits._
    require(tol > 0.0 && tol < resetProbability, "Use 0 < tolerance < 0.15 for rank propagation")
    require(graph.numEdges > 0, "PageRank validation requires at least one directed edge")
    val (rankGraph, iterations) = measured { graph.pageRank(tol) }
    graph.vertices.join(rankGraph.vertices).map { case (vid, ((id, kind), score)) =>
      (id, vid, kind, score)
    }.toDF("id", "vid", "vertex_type", "pagerank")
      .withColumn("tolerance", lit(tol)).withColumn("iterations", lit(iterations))
  }

  def ranked(rows: DataFrame): DataFrame = rows.orderBy(desc("pagerank"), asc("id"))

  def run(spark: SparkSession, graph: US25Loader.TxGraph): Unit = {
    val fixture = sys.env.getOrElse("US25_SOURCE", "fixture") == "fixture"
    val tol = sys.env.getOrElse("US25_TOLERANCE", "0.0001").toDouble
    val target = sys.env.getOrElse("US25_PAGERANK_PATH", if (fixture) testPath else goldPath)
    if (target.startsWith("s3a://")) {
      val conf = spark.sparkContext.hadoopConfiguration
      sys.env.get("MINIO_ROOT_USER").foreach(key => conf.set("fs.s3a.access.key", key))
      sys.env.get("MINIO_ROOT_PASSWORD").foreach(key => conf.set("fs.s3a.secret.key", key))
    }
    val rows = compute(spark, graph, tol).cache()
    try {
      val stats = rows.agg(count("*"), countDistinct("vid"), countDistinct("id"), sum("pagerank")).head()
      val n = stats.getLong(0)
      require(n == graph.numVertices && stats.getLong(1) == n && stats.getLong(2) == n,
        "Missing or duplicate PageRank vertex")
      require(rows.filter("pagerank IS NULL OR isnan(pagerank) OR pagerank <= 0").take(1).isEmpty &&
        math.abs(stats.getDouble(3) - n) <= 1e-8 * n, "Invalid normalized PageRank scores")
      val iterations = rows.select("iterations").head().getInt(0)
      if (fixture) {
        val leaders = ranked(rows).select("id").take(2).map(_.getString(0)).toSet
        require(leaders == Set("D-FRAUD-SHARED-000", "W-88999"), "Unexpected fixture top two")
      }
      val mode = if (fixture && target == testPath) "overwrite" else "errorifexists"
      rows.write.mode(mode).parquet(target)
      val saved = spark.read.parquet(target).select(rows.columns.map(col): _*)
      require(saved.dtypes.sameElements(rows.dtypes), "Parquet schema mismatch")
      require(rows.exceptAll(saved).take(1).isEmpty && saved.exceptAll(rows).take(1).isEmpty,
        "Parquet content mismatch")

      println("===== ST-25-04 | GRAPHX PAGERANK =====")
      println(s"Spark ${spark.version} | master=${spark.sparkContext.master}")
      println("Application: " + spark.sparkContext.applicationId)
      println(s"Vertices=$n | Edges=${graph.numEdges} | Tolerance=$tol | Iterations=$iterations")
      if (fixture) println("US-23 fixture top 2 OK")
      ranked(saved).select(col("id"), col("vertex_type"), round(col("pagerank"), 6).as("pagerank"))
        .show(5, false)
      println(s"Parquet read-back OK | $target")
      println("US-25 PAGERANK OK")
    } finally rows.unpersist()
  }
}

if (!sys.env.get("US25_FULL").contains("1")) US25PageRank.run(spark, us25Graph)
