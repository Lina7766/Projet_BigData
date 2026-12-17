import argparse

import great_expectations as gx
from pyspark.sql import SparkSession, Window, functions as F, types as T


WORK_DIR = "/opt/spark/work-dir"
READING_KEY = ("broadcast_id", "stream_id", "elapsed_s")
READING_SCHEMA = T.StructType(
    [
        T.StructField("broadcast_id", T.StringType()),
        T.StructField("stream_id", T.StringType()),
        T.StructField("priority", T.StringType()),
        T.StructField("elapsed_s", T.IntegerType()),
        T.StructField("link_capacity_kbps", T.IntegerType()),
        T.StructField("target_kbps", T.IntegerType()),
        T.StructField("received_kbps", T.IntegerType()),
        T.StructField("packet_loss_ratio", T.DoubleType()),
        T.StructField("buffer_ms", T.IntegerType()),
        T.StructField("freeze_ms", T.IntegerType()),
    ]
)


def parse_readings(records):
    is_kafka = F.col("source") == "kafka"
    raw = F.col("raw_value")
    envelope = F.coalesce(F.get_json_object(raw, "$.payload"), raw)
    operation = F.get_json_object(envelope, "$.op")
    control_event = is_kafka & (raw.isNull() | operation.isin("d", "t"))
    reading_json = F.when(is_kafka, F.get_json_object(envelope, "$.after")).otherwise(raw)

    return (
        records.where(~F.coalesce(control_event, F.lit(False)))
        .select(
            F.from_json(reading_json, READING_SCHEMA).alias("reading"),
            "source",
            "ingested_at",
            F.struct(
                is_kafka.alias("is_kafka"),
                "ingested_at",
                F.coalesce("partition", F.lit(-1)).alias("partition"),
                F.coalesce("offset", F.lit(-1)).alias("offset"),
                F.sha2(raw, 256).alias("payload_hash"),
            ).alias("_bronze_order"),
        )
        .select("reading.*", "source", "ingested_at", "_bronze_order")
    )


def create_validation():
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="spark_telemetry")
    asset = source.add_dataframe_asset(name="silver_input")
    batch = asset.add_batch_definition_whole_dataframe("readings")
    expectations = gx.expectations

    required_fields = READING_SCHEMA.fieldNames() + ["source", "ingested_at"]
    rules = [expectations.ExpectColumnValuesToNotBeNull(column=name) for name in required_fields]
    rules.extend(
        [
            expectations.ExpectColumnValuesToBeInSet(
                column="source", value_set=["kafka", "parquet"]
            ),
            expectations.ExpectColumnValuesToBeInSet(
                column="priority", value_set=["primary", "secondary"]
            ),
            expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                column_A="target_kbps", column_B="received_kbps", or_equal=True
            ),
        ]
    )
    limits = {
        "elapsed_s": (0, None),
        "link_capacity_kbps": (1, None),
        "target_kbps": (1, None),
        "received_kbps": (0, None),
        "packet_loss_ratio": (0, 1),
        "buffer_ms": (0, None),
        "freeze_ms": (0, 1000),
    }
    rules.extend(
        expectations.ExpectColumnValuesToBeBetween(column=name, min_value=lower, max_value=upper)
        for name, (lower, upper) in limits.items()
    )
    suite = context.suites.add(gx.ExpectationSuite(name="silver_telemetry", expectations=rules))
    return context.validation_definitions.add(
        gx.ValidationDefinition(name="validate_silver_input", data=batch, suite=suite)
    )


def publish_batch(records, batch_id, validation, silver_path):
    readings = parse_readings(records).persist()
    try:
        if readings.isEmpty():
            return

        result = validation.run(batch_parameters={"dataframe": readings}, result_format="BASIC")
        if not result.success:
            failures = [
                f"{check.expectation_config.type} {check.expectation_config.kwargs}"
                for check in result.results
                if not check.success
            ]
            raise ValueError(f"Silver batch {batch_id} failed quality checks: {'; '.join(failures)}")

        ordering = Window.partitionBy(*READING_KEY).orderBy(F.col("_bronze_order").desc())
        latest = readings.withColumn("_rank", F.row_number().over(ordering))
        latest = latest.where(F.col("_rank") == 1).drop("_rank")
        latest.limit(0).write.format("delta").mode("ignore").save(silver_path)

        session = records.sparkSession
        latest.createOrReplaceTempView("incoming_silver_telemetry")
        key_match = " AND ".join(f"stored.{name} = incoming.{name}" for name in READING_KEY)
        try:
            session.sql(
                f"""
                MERGE INTO delta.`{silver_path}` AS stored
                USING incoming_silver_telemetry AS incoming
                ON {key_match}
                WHEN MATCHED AND incoming._bronze_order > stored._bronze_order THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        finally:
            session.catalog.dropTempView("incoming_silver_telemetry")
        evaluated = result.statistics["evaluated_expectations"]
        print(f"Silver batch {batch_id} published after {evaluated} quality checks")
    finally:
        readings.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--inspect", action="store_true")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("Telemetry Silver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    silver_path = f"{WORK_DIR}/silver/telemetry"
    try:
        if args.inspect:
            spark.read.format("delta").load(silver_path).groupBy("source").agg(
                F.count("*").alias("readings"),
                F.countDistinct(*READING_KEY).alias("distinct_keys"),
            ).orderBy("source").show()
            return

        validation = create_validation()
        (
            spark.readStream.format("delta").load(f"{WORK_DIR}/telemetry")
            .writeStream.foreachBatch(
                lambda records, batch_id: publish_batch(records, batch_id, validation, silver_path)
            )
            .option("checkpointLocation", f"{WORK_DIR}/checkpoints/telemetry-silver")
            .trigger(availableNow=True)
            .start()
            .awaitTermination()
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
