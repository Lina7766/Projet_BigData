from pathlib import Path

import psycopg
from pyspark.sql import SparkSession


METRIC_COLUMNS = (
    "broadcast_id",
    "stream_id",
    "priority",
    "readings",
    "freeze_events",
    "freeze_duration_ms",
)
GOLD_PATH = "/opt/spark/work-dir/gold/stream_freezes"


def publish_gold(spark, connection, gold_path):
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('analytics.stream_freezes'))")
        cursor.execute("SELECT to_regclass('analytics.gold_publication')")
        if cursor.fetchone()[0] is None:
            schema = Path(__file__).with_name("analytics.sql").read_text(encoding="utf-8")
            cursor.execute(schema)

        version = spark.sql(f"DESCRIBE HISTORY delta.`{gold_path}` LIMIT 1").first().version
        table_id = spark.sql(f"DESCRIBE DETAIL delta.`{gold_path}`").first().id
        cursor.execute("SELECT gold_table_id, gold_version FROM analytics.gold_publication")
        previous = cursor.fetchone()
        if previous and previous[0] == table_id and previous[1] >= version:
            return version, None

        metrics = spark.read.format("delta").option("versionAsOf", version).load(gold_path)
        cursor.execute("DELETE FROM analytics.stream_freezes")
        columns = ", ".join(METRIC_COLUMNS)
        row_count = 0
        with cursor.copy(f"COPY analytics.stream_freezes ({columns}) FROM STDIN") as copy:
            for row in metrics.select(*METRIC_COLUMNS).toLocalIterator():
                copy.write_row(row)
                row_count += 1

        cursor.execute(
            """
            INSERT INTO analytics.gold_publication (gold_table_id, gold_version)
            VALUES (%s, %s)
            ON CONFLICT (singleton) DO UPDATE
            SET gold_table_id = EXCLUDED.gold_table_id,
                gold_version = EXCLUDED.gold_version,
                published_at = EXCLUDED.published_at
            """,
            (table_id, version),
        )
        return version, row_count


def main():
    spark = (
        SparkSession.builder.appName("Publish Gold to PostgreSQL")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        with psycopg.connect() as connection:
            version, row_count = publish_gold(spark, connection, GOLD_PATH)
        if row_count is None:
            print(f"Gold version {version} is already published in PostgreSQL")
        else:
            print(f"Published {row_count} camera metrics from Gold version {version} to PostgreSQL")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
