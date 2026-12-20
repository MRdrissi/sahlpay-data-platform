// ST-25-03. Run after us25_load_graph.scala in the same spark-shell.
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{asc, col, count, countDistinct, desc, min}

object US25Components {
  private val testPath = "s3a://lake/_tests/us25/components/"
  private val goldPath = "s3a://lake/gold/graph_metrics/graphx/components/"
  private val suspects = Seq("D-FRAUD-SHARED-000", "W-88101", "W-88102", "W-88103", "W-88999")

  def compute(spark: SparkSession, graph: US25Loader.TxGraph): DataFrame = {
    import spark.implicits._
    // Weak connectivity across every US-23 relation, including isolated vertices.
    val labels = graph.connectedComponents().vertices
    graph.vertices.join(labels).map { case (vid, ((id, kind), label)) =>
      (id, vid, kind, label)
    }.toDF("id", "vid", "vertex_type", "component_id")
      .withColumn("component_size", count("*").over(Window.partitionBy("component_id")))
  }

  private def checkFixture(spark: SparkSession, result: DataFrame): Unit = {
    import spark.implicits._
    val base = sys.env.getOrElse("US25_GRAPH_PATH", "graph/fixtures/us23").stripSuffix("/")
    val file = scala.io.Source.fromFile(base + "/expected_metrics.json", "UTF-8")
    val json = try file.mkString finally file.close()
    val groups = spark.read.option("mode", "FAILFAST")
      .schema("connected_components ARRAY<ARRAY<STRING>>").json(Seq(json).toDS())
      .head().getSeq[Seq[String]](0)
    // Collect only the small reference fixture. Compare membership, not just sizes.
    val rows = result.select("id", "vid", "component_id", "component_size").collect()
    val vids = rows.map(r => r.getString(0) -> r.getLong(1)).toMap
    val ids = groups.flatten
    require(groups.forall(_.nonEmpty) && ids.size == rows.length && ids.toSet == vids.keySet,
      "Invalid component membership in expected_metrics.json")
    val expected = groups.flatMap { members =>
      val label = members.map(id => vids(id)).min
      members.map(id => id -> (label, members.size.toLong))
    }.toMap
    rows.foreach { r =>
      val id = r.getString(0)
      require(expected(id) == ((r.getLong(2), r.getLong(3))), s"US-23 component mismatch for $id")
    }
  }

  def run(spark: SparkSession, graph: US25Loader.TxGraph): Unit = {
    val fixture = sys.env.getOrElse("US25_SOURCE", "fixture") == "fixture"
    val target = sys.env.getOrElse("US25_COMPONENTS_PATH", if (fixture) testPath else goldPath)
    if (target.startsWith("s3a://")) {
      val conf = spark.sparkContext.hadoopConfiguration
      sys.env.get("MINIO_ROOT_USER").foreach(key => conf.set("fs.s3a.access.key", key))
      sys.env.get("MINIO_ROOT_PASSWORD").foreach(key => conf.set("fs.s3a.secret.key", key))
    }

    val rows = compute(spark, graph).cache()
    try {
      val stats = rows.agg(count("*"), countDistinct("vid"), countDistinct("id"),
        countDistinct("component_id")).head()
      val n = stats.getLong(0)
      require(n > 0 && n == graph.numVertices && stats.getLong(1) == n && stats.getLong(2) == n,
        "Missing or duplicate vertex")
      val groups = rows.groupBy("component_id").agg(min("vid").as("smallest"), count("*").as("size"))
      require(groups.filter(col("component_id") =!= col("smallest")).take(1).isEmpty,
        "Expected the smallest vid as the component id")
      if (fixture) checkFixture(spark, rows)

      val mode = if (fixture && target == testPath) "overwrite" else "errorifexists"
      rows.write.mode(mode).parquet(target)
      val saved = spark.read.parquet(target).select(rows.columns.map(col): _*)
      require(saved.dtypes.sameElements(rows.dtypes), "Parquet schema mismatch")
      require(rows.exceptAll(saved).take(1).isEmpty && saved.exceptAll(rows).take(1).isEmpty,
        "Parquet content mismatch")

      println("===== ST-25-03 | GRAPHX COMPONENTS =====")
      println(s"Spark ${spark.version} | master=${spark.sparkContext.master}")
      println("Application: " + spark.sparkContext.applicationId)
      println(s"Vertices=$n | Edges=${graph.numEdges} | Components=${stats.getLong(3)}")
      if (fixture) println(s"US-23 expected memberships: $n/$n OK")
      println("Largest components")
      groups.select(col("component_id"), col("size").as("component_size"))
        .orderBy(desc("component_size"), asc("component_id")).show(6, false)
      println("Reference vertices")
      saved.filter(col("id").isin(suspects: _*)).select("id", "component_id", "component_size")
        .orderBy("id").show(5, false)
      println(s"Parquet read-back OK | $target")
      println("US-25 COMPONENTS OK")
    } finally rows.unpersist()
  }
}

if (!sys.env.get("US25_FULL").contains("1")) US25Components.run(spark, us25Graph)
