import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import urllib.request

# --- CONFIGURATION ---
INFLUX_URL = "http://influxdb:8086"
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN") 

if not INFLUX_TOKEN:
    raise SystemExit("INFLUX_TOKEN is not set. Copy .env.example to .env and add your token.")

INFLUX_ORG = "bigdata"
INFLUX_BUCKET = "weblogs"


spark = SparkSession.builder.appName("RailNetworkStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "web-logs")
       .option("startingOffsets", "latest")
       .option("failOnDataLoss", "false")
       .load())

schema = StructType([
    StructField("train_number",   LongType(),   True),
    StructField("departure_date", StringType(), True),
    StructField("train_type",     StringType(), True),
    StructField("category",       StringType(), True),
    StructField("line",           StringType(), True),
    StructField("operator",       StringType(), True),
    StructField("speed",          DoubleType(), True),
    StructField("lat",            DoubleType(), True),
    StructField("lon",            DoubleType(), True),
    StructField("delay_min",      DoubleType(), True),
    StructField("ts_ms",          LongType(),   True),
])

trains_df = (raw.selectExpr("CAST(value AS STRING) AS json_str")
             .select(from_json(col("json_str"), schema).alias("d"))
             .select("d.*")
             .where(col("train_number").isNotNull() & col("ts_ms").isNotNull()))


def tag(value):
    """Escape characters that are special in Influx tag values."""
    return str(value or "UNKNOWN").replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")


def write_to_influx(batch_df, batch_id):
    rows = batch_df.collect()
    print(f"Batch {batch_id}: {len(rows)} rows")
    lines = []
    for r in rows:
        # Fields must be numeric; skip rows that lack coordinates/speed
        if r["lat"] is None or r["lon"] is None or r["speed"] is None:
            continue

        fields = [
            f"speed={float(r['speed'])}",
            f"lat={float(r['lat'])}",
            f"lon={float(r['lon'])}",
        ]
        if r["delay_min"] is not None:
            fields.append(f"delay_min={float(r['delay_min'])}")

        # train_number is now a TAG (before the first space), not a field
        lines.append(
            f"train_locations,"
            f"train_number={tag(r['train_number'])},"
            f"train_type={tag(r['train_type'])},"
            f"category={tag(r['category'])},"
            f"operator={tag(r['operator'])} "
            f"{','.join(fields)} "
            f"{int(r['ts_ms']) * 1_000_000}"
        )

    if not lines:
        return

    url = f"{INFLUX_URL}/api/v2/write?org={INFLUX_ORG}&bucket={INFLUX_BUCKET}&precision=ns"
    req = urllib.request.Request(url, data="\n".join(lines).encode("utf-8"))
    req.add_header("Authorization", f"Token {INFLUX_TOKEN}")
    req.add_header("Content-Type", "text/plain; charset=utf-8")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
         print(f"Batch {batch_id} saved to InfluxDB ({len(lines)} points)")
    except Exception as e:
        print(f"Error sending to InfluxDB: {e}")


q_influx = (trains_df.writeStream
            .foreachBatch(write_to_influx)
            .outputMode("append")
            .start())

q_hdfs = (trains_df.writeStream.format("csv")
          .option("path", "hdfs://namenode:9000/weblogs/trains_live")
          .option("checkpointLocation", "hdfs://namenode:9000/weblogs/checkpoints/trains_v1")
          .option("header", "true")
          .outputMode("append")
          .trigger(processingTime="2 minute")
          .start())

spark.streams.awaitAnyTermination()