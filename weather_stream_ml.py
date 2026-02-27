from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# ---------------------------
# Create Spark Session
# ---------------------------
spark = SparkSession.builder \
    .appName("WeatherMLStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ---------------------------
# Read From Kafka
# ---------------------------
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "global-weather") \
    .option("startingOffsets", "earliest") \
    .load()

# ---------------------------
# Define JSON Schema
# ---------------------------
schema = StructType([
    StructField("city", StringType()),
    StructField("temperature", DoubleType()),
    StructField("wind_speed", DoubleType()),
    StructField("timestamp", StringType())
])

# ---------------------------
# Parse JSON
# ---------------------------
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", to_timestamp("timestamp"))

# ---------------------------
# Window Aggregation (5-min window)
# ---------------------------
aggregated_df = parsed_df \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        window(col("timestamp"), "5 minutes"),
        col("city")
    ) \
    .agg(
        avg("temperature").alias("avg_temp"),
        avg("wind_speed").alias("avg_wind")
    )

# ---------------------------
# Real-Time Anomaly Detection
# ---------------------------
anomaly_df = aggregated_df.withColumn(
    "anomaly_flag",
    when(col("avg_temp") > 40, "HEAT_ANOMALY")
    .when(col("avg_temp") < -10, "COLD_ANOMALY")
    .when(col("avg_wind") > 25, "STORM_ALERT")
    .otherwise("NORMAL")
)

# ---------------------------
# Output To Console
# ---------------------------
query = anomaly_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
