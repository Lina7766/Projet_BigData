import argparse

from pyspark.sql import SparkSession, Window, functions as F


WORK_DIR = "/opt/spark/work-dir"


def aggregate_freezes(readings):
    stream = Window.partitionBy("broadcast_id", "stream_id").orderBy("elapsed_s")
    previous_second = F.lag("elapsed_s").over(stream)
    previous_freeze = F.lag("freeze_ms", 1, 0).over(stream)
    same_episode = (previous_second == F.col("elapsed_s") - 1) & (previous_freeze > 0)
    starts_episode = (F.col("freeze_ms") > 0) & ~F.coalesce(same_episode, F.lit(False))

    return (
        readings.withColumn("starts_episode", starts_episode.cast("long"))
        .groupBy("broadcast_id", "stream_id", "priority")
        .agg(
            F.count("*").alias("readings"),
            F.sum("starts_episode").alias("freeze_events"),
            F.sum("freeze_ms").alias("freeze_duration_ms"),
        )
    )


def publish_freeze_metrics(spark, silver_path, gold_path):
    version = spark.sql(f"DESCRIBE HISTORY delta.`{silver_path}` LIMIT 1").first().version
    table_id = spark.sql(f"DESCRIBE DETAIL delta.`{silver_path}`").first().id
    readings = spark.read.format("delta").option("versionAsOf", version).load(silver_path)

    (
        aggregate_freezes(readings).write.format("delta").mode("overwrite")
        .option("txnAppId", f"stream-freezes-{table_id}")
        .option("txnVersion", version)
        .option("userMetadata", f"Silver version {version}")
        .save(gold_path)
    )
    print(f"Gold is up to date for Silver version {version}")


def show_freeze_metrics(metrics):
    metrics.select(
        "broadcast_id",
        "stream_id",
        "priority",
        "readings",
        "freeze_events",
        F.round(F.col("freeze_duration_ms") / 1000, 3).alias("freeze_seconds"),
    ).orderBy("broadcast_id", "stream_id", "priority").show(truncate=False)

    metrics.groupBy("broadcast_id").agg(
        F.sum("freeze_events").alias("camera_freeze_events"),
        F.round(F.sum("freeze_duration_ms") / 1000, 3).alias("camera_freeze_seconds"),
        F.sum(F.when(F.col("priority") == "primary", F.col("freeze_events")).otherwise(0)).alias(
            "primary_freeze_events"
        ),
        F.round(
            F.sum(F.when(F.col("priority") == "primary", F.col("freeze_duration_ms")).otherwise(0))
            / 1000,
            3,
        ).alias("primary_freeze_seconds"),
    ).orderBy("broadcast_id").show(truncate=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--inspect", action="store_true", help="Show published freeze metrics")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("Telemetry Gold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    gold_path = f"{WORK_DIR}/gold/stream_freezes"
    try:
        if args.inspect:
            show_freeze_metrics(spark.read.format("delta").load(gold_path))
        else:
            publish_freeze_metrics(spark, f"{WORK_DIR}/silver/telemetry", gold_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
