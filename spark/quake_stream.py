"""Earthquake Alert Router: Spark Structured Streaming stage.

Reads the flat JSON events that NiFi publishes on the Kafka topic, one event per
message:

    {"id":"us6000uepy","mag":4.6,"place":"58 km NE of Camiña, Chile",
     "time":1796088718936,"depth":128.8,"level":"ALERT"}

and prints, for every 10-minute event-time window and magnitude class, the
number of events, their average depth and the largest magnitude. Optional
filters (--min-mag, --max-mag, --level, --place, --min-depth, --max-depth)
select which events enter the windows.
"""
import argparse

from pyspark.sql import SparkSession, functions as F, types as T


# The contract with NiFi: exactly the six fields built by the ReplaceText processor.
SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("mag", T.DoubleType()),
    T.StructField("place", T.StringType()),
    T.StructField("time", T.LongType()),     # epoch milliseconds
    T.StructField("depth", T.DoubleType()),  # kilometres
    T.StructField("level", T.StringType()),  # ALERT or NORMAL
])


def parse_events(source):
    """Kafka value (bytes) -> one row per valid event with an event-time column."""
    return (source.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("q"))
            .select("q.*")
            .where(F.col("id").isNotNull() & (F.trim(F.col("id")) != "") &
                   F.col("mag").isNotNull() & ~F.isnan("mag") &
                   F.col("time").isNotNull() &
                   F.col("depth").isNotNull() & ~F.isnan("depth") &
                   F.col("level").isin("ALERT", "NORMAL"))
            .withColumn("event_time", (F.col("time") / F.lit(1000)).cast("timestamp"))
            .withColumn("mag_class",
                        F.when(F.col("mag") >= 6.0, "6+ major")
                        .when(F.col("mag") >= 5.0, "5-5.9 strong")
                        .when(F.col("mag") >= 4.0, "4-4.9 moderate")
                        .when(F.col("mag") >= 3.0, "3-3.9 minor")
                        .otherwise("2.5-2.9 light")))


def apply_filters(events, args):
    """Optional filters chosen on the command line; with none set, every event is kept.

    Returns the filtered events and a readable description of the active filters."""
    conditions = []
    if args.min_mag is not None:
        conditions.append((F.col("mag") >= args.min_mag, f"mag >= {args.min_mag}"))
    if args.max_mag is not None:
        conditions.append((F.col("mag") < args.max_mag, f"mag < {args.max_mag}"))
    if args.level:
        conditions.append((F.col("level") == args.level, f"level = {args.level}"))
    if args.place:
        conditions.append((F.lower(F.col("place")).contains(args.place.lower()),
                           f"place contains '{args.place}'"))
    if args.min_depth is not None:
        conditions.append((F.col("depth") >= args.min_depth, f"depth >= {args.min_depth} km"))
    if args.max_depth is not None:
        conditions.append((F.col("depth") < args.max_depth, f"depth < {args.max_depth} km"))
    for condition, _ in conditions:
        events = events.where(condition)
    return events, [text for _, text in conditions]


def earthquake_stats(events):
    return (events.withWatermark("event_time", "30 minutes")
            .groupBy(F.window("event_time", "10 minutes"), "mag_class")
            .agg(F.count("*").alias("earths"),
                 F.sum(F.when(F.col("level") == "ALERT", 1).otherwise(0)).alias("alerts"),
                 F.round(F.avg("depth"), 1).alias("avg_depth_km"),
                 F.round(F.max("mag"), 1).alias("max_mag")))


# Latest counts per (window, class), kept on the driver so each batch can also print
# the total per window across all classes. Update mode sends only the classes that
# changed, so the totals add the unchanged classes from earlier batches.
WINDOW_CLASSES = {}


def show_batch(batch, batch_id):
    print(f"Batch: {batch_id}", flush=True)
    rows = (batch.select(F.date_format("window.start", "yyyy-MM-dd HH:mm").alias("window_start"),
                         F.date_format("window.end", "HH:mm").alias("window_end"),
                         "mag_class", "earths", "alerts", "avg_depth_km", "max_mag")
            .orderBy(F.col("window_start").desc(), "mag_class"))
    rows.show(1000, truncate=False)
    changed = set()
    for r in rows.collect():
        WINDOW_CLASSES[(r.window_start, r.window_end, r.mag_class)] = (r.earths, r.alerts, r.max_mag)
        changed.add((r.window_start, r.window_end))
    if not changed:
        return
    print("Total per window (all classes):", flush=True)
    header = f"{'window_start':<16} {'window_end':<10} {'earths':>6} {'alerts':>6} {'max_mag':>7}  classes"
    print(header)
    print("-" * len(header))
    for start, end in sorted(changed, reverse=True):
        parts = [(c, v) for (s0, e0, c), v in WINDOW_CLASSES.items() if (s0, e0) == (start, end)]
        earths = sum(v[0] for _, v in parts)
        alerts = sum(v[1] for _, v in parts)
        top = max(v[2] for _, v in parts)
        classes = ", ".join(f"{c.split(' ')[1]} {v[0]}" for c, v in sorted(parts))
        print(f"{start:<16} {end:<10} {earths:>6} {alerts:>6} {top:>7}  {classes}")
    print(flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--checkpoint", required=True,
                        help="Folder that stores Kafka offsets and window state; reuse it to resume")
    parser.add_argument("--offsets", choices=["earliest", "latest"], default="earliest",
                        help="Used only when the checkpoint is new: earliest replays the topic, latest reads new data")
    filters = parser.add_argument_group(
        "filters", "Optional; applied before the windows. Use a new --checkpoint when you change them")
    filters.add_argument("--min-mag", type=float, help="Keep events with mag >= this value")
    filters.add_argument("--max-mag", type=float, help="Keep events with mag < this value")
    filters.add_argument("--level", type=str.upper, choices=["ALERT", "NORMAL"], help="Keep one level only")
    filters.add_argument("--place", help="Keep events whose place contains this text (any case), e.g. Alaska")
    filters.add_argument("--min-depth", type=float, help="Keep events with depth >= this value in km")
    filters.add_argument("--max-depth", type=float, help="Keep events with depth < this value in km")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("Earthquake Alert Router")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", args.topic)
              .option("startingOffsets", args.offsets)
              .load())
    events, active = apply_filters(parse_events(source), args)
    print("Filters: " + (", ".join(active) if active else "none (all events)"), flush=True)
    query = (earthquake_stats(events).writeStream
             .outputMode("update")
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime="10 seconds")
             .foreachBatch(show_batch)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
