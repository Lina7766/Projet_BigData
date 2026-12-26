import argparse

from pyspark.sql import SparkSession, functions as F


def read_kafka(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "video.public.telemetry")
        .option("startingOffsets", "earliest")
        .load()
        .select(
            F.lit("kafka").alias("source"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
            F.col("key").cast("string").alias("raw_key"),
            F.col("value").cast("string").alias("raw_value"),
        )
    )


def read_parquet_history(spark):
    history_path = "/opt/project/history"
    schema = spark.read.option("recursiveFileLookup", "true").parquet(history_path).schema
    return (
        spark.readStream.schema(schema)
        .option("recursiveFileLookup", "true")
        # Historical files can be copied in later with their original modification dates.
        .option("maxFileAge", "36500d")
        .parquet(history_path)
        .select(
            F.lit("parquet").alias("source"),
            F.lit(None).cast("string").alias("topic"),
            F.lit(None).cast("int").alias("partition"),
            F.lit(None).cast("long").alias("offset"),
            F.lit(None).cast("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
            F.lit(None).cast("string").alias("raw_key"),
            F.to_json(F.struct("*"), {"ignoreNullFields": "false"}).alias("raw_value"),
        )
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--inspect", action="store_true")
    parser.add_argument("--parquet", action="store_true", help="Import the files in history/ and exit")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("Telemetry Bronze")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    table_path = "/opt/spark/work-dir/telemetry"
    try:
        if args.inspect:
            table = spark.read.format("delta").load(table_path)
            table.groupBy("source", "topic", "partition").agg(
                F.count("*").alias("rows"),
                F.countDistinct("offset").alias("distinct_offsets"),
                F.min("offset").alias("first_offset"),
                F.max("offset").alias("last_offset"),
            ).show(truncate=False)
            return

        checkpoint = "telemetry-parquet" if args.parquet else "telemetry"
        records = read_parquet_history(spark) if args.parquet else read_kafka(spark)
        writer = records.writeStream.format("delta").outputMode("append").option(
            "checkpointLocation", f"/opt/spark/work-dir/checkpoints/{checkpoint}"
        )
        if args.parquet or args.available_now:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="5 seconds")
        writer.start(table_path).awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
