// ST-23-01. Run with spark-shell --master "local[2]" -i graph/tests/check_us23_scala.scala
// Working directory = repository root. Exit code is nonzero on failure.
import org.apache.spark.sql.functions._

def checkUS23(): Unit = {
  spark.conf.set("spark.sql.session.timeZone", "UTC")
  val base = "graph/fixtures/us23/"
  def read(name: String, ddl: String) = spark.read.schema(ddl)
    .option("mode", "FAILFAST").json(base + name + ".jsonl")
  val tx = read("transactions", "tx_id STRING, type STRING, payer_wallet STRING, payee_id STRING, device_id STRING, city STRING, channel STRING, status STRING, amount_mad DECIMAL(18,2), event_time TIMESTAMP, amount_band STRING")
  val vertices = read("vertices", "id STRING, vid BIGINT, vertex_type STRING")
  val edges = read("edges", "src STRING, dst STRING, src_vid BIGINT, dst_vid BIGINT, relation STRING, tx_count BIGINT, total_mad DECIMAL(28,2), first_seen TIMESTAMP, last_seen TIMESTAMP")
  val events = tx.collect()
  val nodes = vertices.collect()
  val links = edges.collect()
  require(events.length == 13 && nodes.length == 26 && links.length == 21)
  require((events ++ nodes ++ links).forall(row => !row.anyNull))
  val ids = nodes.map(r => r.getString(0) -> r.getLong(1)).toMap
  require(ids.size == 26 && ids.values.toSet.size == 26)
  require(links.forall(e => ids(e.getString(0)) == e.getLong(2) && ids(e.getString(1)) == e.getLong(3)))
  val derived = conv(substring(sha2(col("id"), 256), 1, 15), 16, 10).cast("long")
  require(vertices.filter(col("vid") =!= derived).count() == 0)
  println("US-23 Scala OK | events=13 vertices=26 edges=21")
}

try { checkUS23(); System.exit(0) } catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
