// ST-26-03. Time GraphX on the US-26 common subgraph with the US-13 protocol.
// Load order (graph/run_us26.ps1 -Action graphx), with US25_FULL=1 so that the
// US-25 scripts only define their objects:
//   us25_load_graph, us25_degrees, us25_components, us25_pagerank, us26_fingerprint, us26_graphx
// Same export layout as graph/graphframes/us26_graphframes.py (ST-26-02).
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, count, countDistinct, desc, max, min, sum}
import org.apache.spark.sql.types._

object US26GraphX {
  val Engine = "graphx"
  val Algorithms = Seq("degrees", "components", "pagerank")
  // US-13 protocol, as in spark/batch/us13_benchmark.py
  val WarmupRuns = 1
  val Repetitions = 5
  val Resources = Map(
    "spark.master" -> "spark://spark-master:7077",
    "spark.executor.cores" -> "2",
    "spark.executor.memory" -> "1g",
    "spark.cores.max" -> "4")

  private val keys = Seq(
    StructField("id", StringType, false),
    StructField("vid", LongType, false),
    StructField("vertex_type", StringType, false))
  val Schemas: Map[String, StructType] = Map(
    "degrees" -> StructType(keys ++ Seq(
      StructField("in_degree", LongType, false),
      StructField("out_degree", LongType, false),
      StructField("degree", LongType, false))),
    "components" -> StructType(keys ++ Seq(
      StructField("component_id", LongType, false),
      StructField("component_size", LongType, false))),
    "pagerank" -> StructType(keys :+ StructField("pagerank", DoubleType, false)))
  val TimingSchema = StructType(Seq(
    StructField("engine", StringType, false),
    StructField("algorithm", StringType, false),
    StructField("repetition", IntegerType, false),
    StructField("seconds", DoubleType, false),
    StructField("vertices", LongType, false),
    StructField("edges", LongType, false),
    StructField("application_id", StringType, false)))

  case class Measure(algorithm: String, timings: Seq[Double], rows: Array[Row]) {
    def median: Double = {
      val s = timings.sorted
      if (s.size % 2 == 1) s(s.size / 2) else (s(s.size / 2 - 1) + s(s.size / 2)) / 2.0
    }
  }

  def resultPath(root: String, algorithm: String): String = s"$root/$Engine/$algorithm/"
  def timingsPath(root: String): String = s"$root/timings/$Engine/"

  /** Same columns and types as ST-26-02; the measured block ends with collect(). */
  def frame(spark: SparkSession, graph: US25Loader.TxGraph, algorithm: String, tol: Double): DataFrame = {
    val raw = algorithm match {
      case "degrees" => US25Degrees.compute(spark, graph)
      case "components" => US25Components.compute(spark, graph)
      case "pagerank" => US25PageRank.compute(spark, graph, tol)
      case other => throw new IllegalArgumentException("Unknown algorithm " + other)
    }
    raw.select(Schemas(algorithm).fields.map(f => col(f.name).cast(f.dataType)): _*)
  }

  def measure(spark: SparkSession, graph: US25Loader.TxGraph, algorithm: String, tol: Double): Measure = {
    (1 to WarmupRuns).foreach(_ => frame(spark, graph, algorithm, tol).collect())
    var last: Array[Row] = Array.empty
    val timings = (1 to Repetitions).map { _ =>
      val start = System.nanoTime()
      last = frame(spark, graph, algorithm, tol).collect()
      (System.nanoTime() - start) / 1e9
    }
    Measure(algorithm, timings, last)
  }

  private def checkResources(spark: SparkSession): Unit = {
    val conf = spark.sparkContext.getConf
    if (spark.sparkContext.master.startsWith("local")) {
      println("Resources: local test run, protocol check skipped")
    } else {
      val actual = Resources.keys.map(k => k -> conf.get(k, "unset")).toMap
      require(actual == Resources, s"Resources differ from the US-13 protocol: $actual")
      println("Resources: " + actual.toSeq.sorted.mkString(", "))
    }
  }

  private def summary(algorithm: String, rows: DataFrame, n: Long, m: Long): String = {
    val stats = rows.agg(count("*"), countDistinct("id")).head()
    require(stats.getLong(0) == n && stats.getLong(1) == n, s"$algorithm: wrong vertex coverage")
    algorithm match {
      case "degrees" =>
        val total = rows.agg(sum("degree")).head().getLong(0)
        require(total == 2 * m, s"Sum of degrees $total != 2 x $m")
        s"sum(degree)=$total"
      case "components" =>
        val groups = rows.groupBy("component_id").agg(count("*").as("size"),
          min("vid").as("smallest"), max("component_size").as("declared"))
        require(groups.filter("component_id <> smallest OR size <> declared").take(1).isEmpty,
          "Component id is not the smallest vid, or wrong size")
        val largest = groups.orderBy(desc("size")).limit(3).collect().map(_.getLong(1))
        s"components=${groups.count()} largest=${largest.mkString("[", ", ", "]")}"
      case _ =>
        val total = rows.agg(sum("pagerank")).head().getDouble(0)
        require(math.abs(total - n) <= 1e-6 * n && rows.filter("pagerank <= 0").take(1).isEmpty,
          s"PageRank scores do not sum to $n: $total")
        val top = rows.orderBy(desc("pagerank"), col("id")).head()
        f"sum=$total%.6f top=${top.getString(0)} (${top.getDouble(3)}%.6f)"
    }
  }

  def run(spark: SparkSession, graph: US25Loader.TxGraph): Unit = {
    val sc = spark.sparkContext
    require(sys.env.get("US25_FULL").contains("1"), "Set US25_FULL=1 so US-25 scripts do not run")
    val root = sys.env.getOrElse("US26_COMPARISON_ROOT", "s3a://lake/gold/graph_comparison").stripSuffix("/")
    val tol = sys.env.getOrElse("US25_TOLERANCE", "0.0001").toDouble
    val overwrite = sys.env.get("US26_OVERWRITE").contains("1")
    println("===== ST-26-03 | GRAPHX =====")
    println(s"Spark ${spark.version} | master=${sc.master} | ${sc.applicationId}")
    checkResources(spark)

    val targets = Algorithms.map(resultPath(root, _)) :+ timingsPath(root)
    val existing = targets.filter { p =>
      val path = new Path(p)
      path.getFileSystem(sc.hadoopConfiguration).exists(path)
    }
    require(existing.isEmpty || overwrite,
      s"Already exported: ${existing.mkString(", ")}. Use -Overwrite to measure again.")

    val n = graph.numVertices
    val m = graph.numEdges
    println(s"PageRank tolerance=$tol | warm-up=$WarmupRuns + repetitions=$Repetitions per algorithm (US-13)")
    val measures = Algorithms.map { algorithm =>
      sc.setJobGroup("us26-graphx-" + algorithm, "US-26 | GraphX | " + algorithm)
      println(s"Measuring $algorithm...")
      val result = measure(spark, graph, algorithm, tol)
      val rows = spark.createDataFrame(sc.parallelize(result.rows.toSeq), Schemas(algorithm))
      println(s"  $algorithm: ${summary(algorithm, rows, n, m)}")
      rows.write.mode("overwrite").parquet(resultPath(root, algorithm))
      val saved = spark.read.parquet(resultPath(root, algorithm))
      require(saved.dtypes.sameElements(rows.dtypes) &&
        rows.exceptAll(saved).take(1).isEmpty && saved.exceptAll(rows).take(1).isEmpty,
        s"$algorithm: Parquet content mismatch")
      result
    }
    sc.setJobGroup("us26-graphx-export", "US-26 | GraphX | export")

    val timingRows = measures.flatMap { r =>
      r.timings.zipWithIndex.map { case (seconds, i) =>
        Row(Engine, r.algorithm, i + 1, seconds, n, m, sc.applicationId)
      }
    }
    val timing = spark.createDataFrame(sc.parallelize(timingRows), TimingSchema)
    timing.write.mode("overwrite").parquet(timingsPath(root))
    require(spark.read.parquet(timingsPath(root)).count() == timingRows.size, "Timing rows mismatch")
    sc.clearJobGroup()

    println()
    println("===== ST-26-03 | GRAPHX TIMINGS (seconds) =====")
    println(f"${"Approach"}%-24s | ${"Median (s)"}%11s | ${"Min (s)"}%8s | ${"Max (s)"}%8s | ${"Runs"}%7s")
    println("-" * 70)
    measures.sortBy(_.median).foreach { r =>
      println(f"${Engine + "." + r.algorithm}%-24s | ${r.median}%11.3f | ${r.timings.min}%8.3f" +
        f" | ${r.timings.max}%8.3f | ${r.timings.size}%7d")
    }
    println("Results: " + Algorithms.map(resultPath(root, _)).mkString(", "))
    println("Timings: " + timingsPath(root))
    println("US-26 GRAPHX OK")
  }
}

US26GraphX.run(spark, us25Graph)
