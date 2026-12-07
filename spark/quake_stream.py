import argparse

from pyspark.sql import SparkSession, functions as F, types as T


SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("properties", T.StructType([
        T.StructField("mag", T.DoubleType()),
        T.StructField("place", T.StringType()),
        T.StructField("time", T.LongType()),
        T.StructField("type", T.StringType()),
    ])),
    T.StructField("geometry", T.StructType([
        T.StructField("coordinates", T.ArrayType(T.DoubleType())),
    ])),
])


def earthquake_stats(source, spark):
    events = (source.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("event"))
        .select(
            F.col("event.id").alias("id"),
            F.col("event.properties.mag").alias("magnitude"),
            F.col("event.properties.type").alias("event_type"),
            F.col("event.geometry.coordinates").getItem(2).alias("depth_km"),
            (F.col("event.properties.time") / F.lit(1000)).cast("timestamp").alias("event_time"),
        )
        .where(F.col("id").isNotNull() & (F.trim(F.col("id")) != "") &
               F.col("magnitude").isNotNull() & ~F.isnan("magnitude") &
               (F.col("event_type") == "earthquake") & F.col("event_time").isNotNull() &
               F.col("depth_km").isNotNull() & ~F.isnan("depth_km"))
        .withColumn("level", F.when(F.col("magnitude") >= 4.5, "HIGH")
                    .when(F.col("magnitude") >= 2.5, "MEDIUM").otherwise("LOW")))

    levels = spark.createDataFrame([
        ("LOW", "Below 2.5"),
        ("MEDIUM", "2.5 to below 4.5"),
        ("HIGH", "4.5 or higher"),
    ], ["level", "magnitude_band"])

    return (events.join(F.broadcast(levels), "level")
        .withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "level", "magnitude_band")
        .agg(F.count("*").alias("earthquake_count"),
             F.round(F.avg("depth_km"), 3).alias("avg_depth_km")))


def show_batch(batch, batch_id):
    print(f"Spark batch {batch_id}", flush=True)
    (batch.select("window.start", "window.end", "level", "magnitude_band",
                  "earthquake_count", "avg_depth_km")
     .orderBy("start", "level")
     .show(100, truncate=False))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--checkpoint", required=True)
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("Earthquake Alert Router")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", args.topic)
              .option("startingOffsets", "earliest").load())
    query = (earthquake_stats(source, spark).writeStream
             .outputMode("update").option("checkpointLocation", args.checkpoint)
             .trigger(processingTime="5 seconds").foreachBatch(show_batch).start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
