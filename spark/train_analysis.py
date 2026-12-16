from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, max as smax, round as sround, desc, row_number
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("RailSummaryAnalysis").getOrCreate()

df = (spark.read.option("header", "true").option("inferSchema", "true")
      .csv("hdfs://namenode:9000/weblogs/trains_live"))

print("Total position records:", df.count())

# 1) Summary per train category (Commuter / Long-distance / ...)
summary = (df.groupBy("category")
           .agg(count("*").alias("records"),
                sround(avg("speed"), 1).alias("avg_speed_kmh"),
                sround(avg("delay_min"), 2).alias("avg_delay_min"),
                smax("delay_min").alias("max_delay_min"))
           .orderBy(desc("records")))
print("SUMMARY BY CATEGORY")
summary.show(truncate=False)

# 2) Most delayed trains (latest record per train)
w = Window.partitionBy("train_number", "departure_date").orderBy(desc("ts_ms"))
latest = (df.withColumn("rn", row_number().over(w)).where(col("rn") == 1).drop("rn"))
worst = (latest.where(col("delay_min").isNotNull())
         .select("train_number", "train_type", "category", "operator", "delay_min", "speed")
         .orderBy(desc("delay_min")).limit(20))
print("TOP 20 MOST DELAYED TRAINS")
worst.show(truncate=False)

summary.coalesce(1).write.mode("overwrite").option("header", "true") \
    .csv("hdfs://namenode:9000/weblogs/analysis/train_summary")
worst.coalesce(1).write.mode("overwrite").option("header", "true") \
    .csv("hdfs://namenode:9000/weblogs/analysis/top_delayed_trains")

spark.stop()