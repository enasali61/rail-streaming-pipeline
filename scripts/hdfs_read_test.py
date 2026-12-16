from pyspark.sql import SparkSession

# Create a Spark application
spark = SparkSession.builder \
    .appName("HDFSReadTest") \
    .getOrCreate()

# Location of our existing logs in Hadoop
input_path = "hdfs://namenode:9000/weblogs/data/FlumeData.*"

# Read the log files as a DataFrame
logs = spark.read.text(input_path)

# Count all log records
print("TOTAL LOG LINES:", logs.count())

# Display five records
logs.show(5, truncate=False)

spark.stop()
