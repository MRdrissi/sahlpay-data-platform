// ST-26-01 | spark-shell -i graph/graphx/us26_fingerprint.scala
// Reads the published US-26 subgraph and prints the same fingerprint line as
// graph/graphframes/us26_subgraph.py. Path: env US26_SUBGRAPH_PATH.
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{array_sort, col, collect_list, concat_ws, sha2}

object US26Fingerprint {
  // Same expression as _sorted_sha in us26_subgraph.py.
  def sortedSha(frame: DataFrame, key: Column): String =
    frame.agg(sha2(concat_ws("\n", array_sort(collect_list(key))), 256)).head().getString(0)

  def line(vertices: DataFrame, edges: DataFrame): String = {
    val vertexSha = sortedSha(vertices, col("id"))
    val edgeSha = sortedSha(edges, concat_ws("|", col("src"), col("dst"), col("relation")))
    s"US-26 FINGERPRINT vertices=${vertices.count()} edges=${edges.count()} " +
      s"vertex_sha=$vertexSha edge_sha=$edgeSha"
  }

  def run(spark: SparkSession): Unit = {
    val root = sys.env.getOrElse("US26_SUBGRAPH_PATH", "s3a://lake/gold/graph_comparison/subgraph/")
      .stripSuffix("/")
    if (root.startsWith("s3a://")) {
      val conf = spark.sparkContext.hadoopConfiguration
      sys.env.get("MINIO_ROOT_USER").foreach(key => conf.set("fs.s3a.access.key", key))
      sys.env.get("MINIO_ROOT_PASSWORD").foreach(key => conf.set("fs.s3a.secret.key", key))
    }
    spark.sparkContext.setLogLevel("ERROR")
    val vertices = spark.read.parquet(root + "/vertices")
    val edges = spark.read.parquet(root + "/edges")
    println("===== ST-26-01 | SCALA FINGERPRINT =====")
    println(s"Spark ${spark.version} | master=${spark.sparkContext.master}")
    println("Source: " + root)
    println(line(vertices, edges))
    println("US-26 SCALA FINGERPRINT OK")
  }
}

US26Fingerprint.run(spark)
