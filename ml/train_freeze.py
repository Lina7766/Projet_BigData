import argparse
import json
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, Window, functions as F


HORIZON_S = 30
LOOKBACK_S = 10
MINIMUM_FREEZE_MS = 1000
FEATURES = (
    "buffer_ms", "buffer_min_ms", "buffer_mean_ms", "link_capacity_kbps",
    "target_kbps", "received_kbps", "delivery_ratio", "delivery_mean",
    "packet_loss_ratio", "loss_mean",
)
BUFFER_THRESHOLDS_MS = tuple(range(0, 3501, 100))
DEFAULT_DATA = "/opt/project/history/history-s42-b12-t300-c3"
LIVE_MODEL_PATH = Path("/opt/spark/work-dir/live_model.json")


def make_examples(readings):
    timeline = Window.partitionBy("broadcast_id", "stream_id").orderBy("elapsed_s")
    past = timeline.rangeBetween(1 - LOOKBACK_S, 0)
    future = timeline.rangeBetween(1, HORIZON_S)
    return (
        readings.withColumn("delivery_ratio", F.col("received_kbps") / F.col("target_kbps"))
        .withColumn("buffer_min_ms", F.min("buffer_ms").over(past))
        .withColumn("buffer_mean_ms", F.avg("buffer_ms").over(past))
        .withColumn("delivery_mean", F.avg("delivery_ratio").over(past))
        .withColumn("loss_mean", F.avg("packet_loss_ratio").over(past))
        .withColumn("label", (F.sum("freeze_ms").over(future) >= MINIMUM_FREEZE_MS).cast("double"))
        .withColumn("_future_readings", F.count("freeze_ms").over(future))
        .where(F.col("_future_readings") == HORIZON_S)
        .drop("_future_readings")
    )


def split_broadcasts(broadcast_ids, seed):
    ids = sorted(set(broadcast_ids))
    if len(ids) < 4:
        raise ValueError("Provide at least four historical broadcasts.")
    Random(seed).shuffle(ids)
    test_count = max(1, (len(ids) + 3) // 4)
    return sorted(ids[test_count:]), sorted(ids[:test_count])


def confusion_columns(prediction):
    positive = F.col("label") == 1
    return [
        F.count(F.when(positive & prediction, 1)).alias("tp"),
        F.count(F.when(~positive & prediction, 1)).alias("fp"),
        F.count(F.when(positive & ~prediction, 1)).alias("fn"),
        F.count(F.when(~positive & ~prediction, 1)).alias("tn"),
    ]


def choose_buffer_threshold(training):
    # Aggregate by observed buffer level before comparing candidate thresholds.
    levels = training.groupBy("buffer_ms", "label").count()
    candidates = training.sparkSession.createDataFrame(
        [(value,) for value in BUFFER_THRESHOLDS_MS], "threshold_ms INT"
    )
    alert = F.col("buffer_ms") <= F.col("threshold_ms")
    positive = F.col("label") == 1
    count = F.col("count")
    scores = candidates.crossJoin(levels).groupBy("threshold_ms").agg(
        F.sum(F.when(alert & positive, count).otherwise(0)).alias("tp"),
        F.sum(F.when(alert & ~positive, count).otherwise(0)).alias("fp"),
        F.sum(F.when(~alert & positive, count).otherwise(0)).alias("fn"),
    )
    f1 = (2 * F.col("tp")) / (2 * F.col("tp") + F.col("fp") + F.col("fn"))
    return scores.orderBy(f1.desc_nulls_last(), "threshold_ms").first().threshold_ms


def evaluate(test, prediction):
    counts = test.agg(*confusion_columns(prediction)).first().asDict()
    tp, fp, fn, tn = (counts[key] for key in ("tp", "fp", "fn", "tn"))
    return {
        **counts,
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn),
        "f1": 2 * tp / (2 * tp + fp + fn),
        "false_positive_rate": fp / (fp + tn),
    }


def main():
    parser = argparse.ArgumentParser(description="Predict a telemetry freeze within 30 seconds.")
    parser.add_argument("--parquet", default=DEFAULT_DATA)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--live-export", action=argparse.BooleanOptionalAction, default=True,
        help="Update the model file loaded by the live scorer at startup.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Telemetry freeze prediction").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        readings = spark.read.option("recursiveFileLookup", "true").parquet(args.parquet)
        if (
            readings.groupBy("broadcast_id", "stream_id", "elapsed_s").count()
            .where("count > 1").limit(1).count()
        ):
            raise ValueError("History must have at most one reading per broadcast, camera and second.")

        examples = make_examples(readings).cache()
        train_ids, test_ids = split_broadcasts(
            [row.broadcast_id for row in examples.select("broadcast_id").distinct().collect()], args.seed
        )
        training = examples.where(F.col("broadcast_id").isin(train_ids))
        testing = examples.where(F.col("broadcast_id").isin(test_ids))
        train_counts = {row.label: row["count"] for row in training.groupBy("label").count().collect()}
        test_counts = {row.label: row["count"] for row in testing.groupBy("label").count().collect()}
        if set(train_counts) != {0.0, 1.0} or set(test_counts) != {0.0, 1.0}:
            raise ValueError("The train and test broadcasts must each contain both label classes.")

        logistic = LogisticRegression(maxIter=30, regParam=0.01, threshold=0.5)
        pipeline = Pipeline(stages=[VectorAssembler(inputCols=list(FEATURES), outputCol="features"), logistic])
        mlflow.set_experiment("telemetry-freeze-30s")
        with mlflow.start_run(run_name="spark-logistic-1000ms-vs-buffer") as run:
            mlflow.log_params({
                "parquet": args.parquet, "split_seed": args.seed, "horizon_seconds": HORIZON_S,
                "label_min_future_freeze_ms": MINIMUM_FREEZE_MS,
                "feature_lookback_seconds": LOOKBACK_S, "features": ",".join(FEATURES),
                "train_broadcasts": len(train_ids), "test_broadcasts": len(test_ids),
                "logistic_probability_threshold": logistic.getThreshold(),
                "logistic_regularization": logistic.getRegParam(),
                "logistic_max_iterations": logistic.getMaxIter(),
                "buffer_threshold_min_ms": min(BUFFER_THRESHOLDS_MS),
                "buffer_threshold_max_ms": max(BUFFER_THRESHOLDS_MS),
                "buffer_threshold_step_ms": BUFFER_THRESHOLDS_MS[1] - BUFFER_THRESHOLDS_MS[0],
                "buffer_threshold_selection": "max_training_f1",
            })
            threshold = choose_buffer_threshold(training)
            mlflow.log_param("buffer_threshold_ms", threshold)
            model = pipeline.fit(training)
            fitted = model.stages[-1]
            live_model = {
                "run_id": run.info.run_id, "horizon_seconds": HORIZON_S,
                "lookback_seconds": LOOKBACK_S, "minimum_freeze_ms": MINIMUM_FREEZE_MS,
                "features": list(FEATURES), "coefficients": fitted.coefficients.toArray().tolist(),
                "intercept": fitted.intercept, "threshold": fitted.getThreshold(),
            }
            mlflow.log_dict(live_model, "live_model.json")
            scored = model.transform(testing)
            results = {
                "spark_logistic": evaluate(scored, F.col("prediction") == 1),
                "buffer_threshold": evaluate(testing, F.col("buffer_ms") <= threshold),
            }
            mlflow.log_dict({"train": train_ids, "test": test_ids}, "broadcast_split.json")
            mlflow.log_metrics({
                "train_rows": sum(train_counts.values()), "test_rows": sum(test_counts.values()),
                "test_positive_rows": test_counts[1.0],
                **{f"{name}_{metric}": value for name, scores in results.items() for metric, value in scores.items()},
            })
            with TemporaryDirectory() as temp:
                model_path = str(Path(temp) / "spark_model")
                model.write().save(model_path)
                mlflow.log_artifacts(model_path, "spark_model")

        saved = mlflow.MlflowClient().get_run(run.info.run_id)
        if args.live_export:
            with TemporaryDirectory(dir=LIVE_MODEL_PATH.parent) as temp:
                staged = Path(temp) / LIVE_MODEL_PATH.name
                staged.write_text(json.dumps(live_model), encoding="utf-8")
                staged.replace(LIVE_MODEL_PATH)
        print(json.dumps({
            "mlflow_run_id": saved.info.run_id, "mlflow_status": saved.info.status,
            "train_broadcasts": len(train_ids), "test_broadcasts": len(test_ids),
            "train_rows": sum(train_counts.values()), "test_rows": sum(test_counts.values()),
            "test_positive_rows": test_counts[1.0], "buffer_threshold_ms": threshold,
            "test_metrics": results,
        }, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
