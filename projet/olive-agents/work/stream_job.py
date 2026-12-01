"""Spark Structured Streaming job.

Reads soil-readings, then
  1. archives every reading in Parquet (data/readings, one folder per day)      [given]
  2. computes, every 10 minutes and for each plot, the average and minimum moisture,
     and sends this "plot status" to the Kafka topic plot-status               [TODO 1, TODO 2]

Run (in the spark container):
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/work/stream_job.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

BOOTSTRAP = "kafka:9092"
WORK = "/opt/work"

spark = SparkSession.builder.appName("olive-stream").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

SCHEMA = StructType([StructField("ts", StringType()), StructField("plot_id", StringType()),
                     StructField("sensor_id", StringType()), StructField("soil_moisture", DoubleType())])

readings = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", "soil-readings")
            .option("startingOffsets", "latest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r"))
            .select("r.*")
            .withColumn("ts", F.to_timestamp("ts")))

# 1. Archive of the raw readings (used by the question-answering agent) ------------- given
archive = (readings.withColumn("day", F.to_date("ts"))
           .writeStream.format("parquet")
           .option("path", f"{WORK}/data/readings")
           .option("checkpointLocation", f"{WORK}/checkpoints/readings")
           .partitionBy("day")
           .trigger(processingTime="30 seconds")
           .start())

# 2. Plot status every 10 minutes ----------------------------------------------------
# TODO 1: with a watermark of 10 minutes on "ts", group the readings by
#         10-minute window and plot_id, and compute:
#           avg_moisture (rounded to 1 decimal), min_moisture, n_readings
raise NotImplementedError("TODO 1: write your code here")

# TODO 2: Kafka needs two string columns: "key" (the plot_id) and "value" (a JSON text with
#         window_start, plot_id, avg_moisture, min_moisture, n_readings).
#         Hint: F.to_json(F.struct(...)) and F.col("window.start").cast("string")
raise NotImplementedError("TODO 2: write your code here")

query = (to_kafka.writeStream.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("topic", "plot-status")
         .option("checkpointLocation", f"{WORK}/checkpoints/plot-status")
         .outputMode("append")                        # one message per window, once it is final
         .trigger(processingTime="10 seconds")
         .start())

print("Streaming job running: soil-readings → plot-status + Parquet archive. Ctrl+C to stop.")
spark.streams.awaitAnyTermination()
