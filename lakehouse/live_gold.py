import json
import math
from collections import defaultdict, deque
from datetime import timedelta
from pathlib import Path
from statistics import mean
from time import perf_counter, sleep

import psycopg
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.transaction import CommitProperties, Transaction
from psycopg.rows import dict_row
from pyspark.sql import SparkSession, functions as F


WORK_DIR = Path("/opt/spark/work-dir")
CHECKPOINT = WORK_DIR / "checkpoints/live_gold"
GOLD_PATH = str(WORK_DIR / "gold/live_freeze_scores")
SCORE_EVERY_SECONDS = 5
COLUMNS = (
    "broadcast_id", "stream_id", "priority", "elapsed_s", "replay_at", "risk_score",
    "alert", "readings", "freeze_events", "freeze_duration_ms", "model_run_id",
)
SCHEMA = (
    "broadcast_id STRING, stream_id STRING, priority STRING, elapsed_s INT, replay_at TIMESTAMP, "
    "risk_score DOUBLE, alert BOOLEAN, readings BIGINT, freeze_events BIGINT, "
    "freeze_duration_ms BIGINT, model_run_id STRING"
)


def probability(row, window, model):
    buffers = [reading["buffer_ms"] for reading in window]
    features = {
        **row,
        "buffer_min_ms": min(buffers),
        "buffer_mean_ms": mean(buffers),
        "delivery_ratio": row["received_kbps"] / row["target_kbps"],
        "delivery_mean": mean(reading["received_kbps"] / reading["target_kbps"] for reading in window),
        "loss_mean": mean(reading["packet_loss_ratio"] for reading in window),
    }
    log_odds = model["intercept"] + sum(
        coefficient * features[name]
        for name, coefficient in zip(model["features"], model["coefficients"], strict=True)
    )
    if log_odds >= 0:
        return 1 / (1 + math.exp(-log_odds))
    odds = math.exp(log_odds)
    return odds / (1 + odds)


def score_stream(rows, scored_through, model):
    window = deque()
    totals = defaultdict(lambda: [0, 0, 0])
    previous = None
    origin = rows[0]["ingested_at"] - timedelta(seconds=rows[0]["elapsed_s"])
    for row in rows:
        second = row["elapsed_s"]
        window.append(row)
        while window[0]["elapsed_s"] <= second - model["lookback_seconds"]:
            window.popleft()

        frozen = row["freeze_ms"] > 0
        started_episode = frozen and (
            previous is None or previous["elapsed_s"] != second - 1 or previous["freeze_ms"] == 0
        )
        metrics = totals[row["priority"]]
        metrics[0] += 1
        metrics[1] += started_episode
        metrics[2] += row["freeze_ms"]
        previous = row
        # Seconds 4, 9, ... include every fifth reading and the last reading of a 120-second replay.
        if second > scored_through and (second + 1) % SCORE_EVERY_SECONDS == 0:
            risk = probability(row, window, model)
            yield (
                row["broadcast_id"], row["stream_id"], row["priority"], second,
                origin + timedelta(seconds=second), risk, risk > model["threshold"],
                *metrics, model["run_id"],
            )


def append_scores(scores, batch_id, query_id):
    table = DeltaTable(GOLD_PATH)
    version = table.transaction_version(query_id)
    if version is not None and version >= batch_id:
        return
    schema = pa.schema(table.schema().to_arrow())
    records = pa.Table.from_pylist(
        [dict(zip(COLUMNS, score, strict=True)) for score in scores], schema=schema
    )
    write_deltalake(
        table, records, mode="append",
        commit_properties=CommitProperties(app_transactions=[Transaction(query_id, batch_id)]),
    )


def publish_batch(batch, batch_id, model):
    started = perf_counter()
    watermarks = {}
    for row in batch.collect():
        key = (row.broadcast_id, row.stream_id)
        watermarks[key] = max(watermarks.get(key, -1), row.elapsed_s)
    if not watermarks:
        return

    collected = perf_counter()
    with psycopg.connect(row_factory=dict_row) as connection, connection.cursor() as cursor:
        scores = []
        for (broadcast_id, stream_id), latest in watermarks.items():
            cursor.execute(
                """SELECT coalesce(max(elapsed_s), -1) AS second FROM analytics.live_freeze_scores
                   WHERE broadcast_id = %s AND stream_id = %s""",
                (broadcast_id, stream_id),
            )
            scored_through = cursor.fetchone()["second"]
            latest_tick = ((latest + 1) // SCORE_EVERY_SECONDS) * SCORE_EVERY_SECONDS - 1
            if latest_tick <= scored_through:
                continue
            cursor.execute(
                """SELECT broadcast_id, stream_id, priority, elapsed_s, link_capacity_kbps,
                          target_kbps, received_kbps, packet_loss_ratio, buffer_ms, freeze_ms, ingested_at
                   FROM public.telemetry
                   WHERE broadcast_id = %s AND stream_id = %s AND elapsed_s <= %s
                   ORDER BY elapsed_s""",
                (broadcast_id, stream_id, latest_tick),
            )
            rows = cursor.fetchall()
            if rows:
                scores.extend(score_stream(rows, scored_through, model))
        if not scores:
            return

        query_id = json.loads((CHECKPOINT / "metadata").read_text())["id"]
        scored = perf_counter()
        append_scores(scores, batch_id, query_id)
        committed = perf_counter()
        columns = ", ".join(COLUMNS)
        placeholders = ", ".join(["%s"] * len(COLUMNS))
        cursor.executemany(
            f"INSERT INTO analytics.live_freeze_scores ({columns}) VALUES ({placeholders}) "
            "ON CONFLICT (broadcast_id, stream_id, elapsed_s) DO NOTHING",
            scores,
        )
    print(json.dumps({
        "batch": batch_id, "scores": len(scores),
        "collect_ms": round((collected - started) * 1000),
        "score_ms": round((scored - collected) * 1000),
        "delta_ms": round((committed - scored) * 1000),
        "postgres_ms": round((perf_counter() - committed) * 1000),
    }), flush=True)


def main():
    model = json.loads(Path("/opt/model-store/live_model.json").read_text())
    if model["horizon_seconds"] != 30 or model["minimum_freeze_ms"] != 1000:
        raise ValueError("The scoring model must predict at least 1,000 ms of freezing within 30 seconds.")
    with psycopg.connect(autocommit=True) as connection:
        connection.execute(Path("/opt/schema/live_scoring.sql").read_text(encoding="utf-8"))

    spark = (
        SparkSession.builder.appName("Telemetry live Gold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{GOLD_PATH}` ({SCHEMA}) USING DELTA")
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "video.public.telemetry")
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", 500)
            .load()
        )
        raw = F.col("value").cast("string")
        envelope = F.coalesce(F.get_json_object(raw, "$.payload"), raw)
        ticks = source.where(F.get_json_object(envelope, "$.op") == "c").select(
            F.get_json_object(envelope, "$.after.broadcast_id").alias("broadcast_id"),
            F.get_json_object(envelope, "$.after.stream_id").alias("stream_id"),
            F.get_json_object(envelope, "$.after.elapsed_s").cast("int").alias("elapsed_s"),
        ).where(F.col("broadcast_id").startswith("live-") & F.col("elapsed_s").isNotNull())
        query = (
            ticks.writeStream.foreachBatch(lambda batch, batch_id: publish_batch(batch, batch_id, model))
            .option("checkpointLocation", str(CHECKPOINT))
            .trigger(processingTime="5 seconds")
            .start()
        )
        while query.isActive and query.status["message"] != "Waiting for data to arrive":
            sleep(1)
        if query.isActive:
            print(f"Live Gold stream ready using MLflow run {model['run_id']}", flush=True)
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
