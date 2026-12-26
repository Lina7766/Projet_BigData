"""Generate a reproducible Parquet history for the video telemetry pipeline."""

import argparse
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory


SCHEMA = """
    broadcast_id STRING, stream_id STRING, priority STRING, elapsed_s INT,
    link_capacity_kbps INT, target_kbps INT, received_kbps INT,
    packet_loss_ratio DOUBLE, buffer_ms INT, freeze_ms INT
"""
HISTORY_DIR = Path("/opt/project/history")


def simulate_broadcast(index, dataset, seconds, streams, seed):
    rng = Random(f"{seed}:{index}")
    bitrates = [rng.randrange(3200, 5201, 100)]
    bitrates.extend(rng.randrange(2000, 3601, 100) for _ in range(streams - 1))
    nominal_demand = sum(bitrates)
    stream_info = [
        (f"cam-{camera + 1}", "primary" if camera == 0 else "secondary")
        for camera in range(streams)
    ]
    broadcast_id = f"{dataset}-direct-{index + 1:04d}"
    maximum_buffer = rng.randrange(1500, 3501, 100)
    buffers = [maximum_buffer] * streams

    # Each interval may contain a new drop with its own onset, duration and severity.
    for interval_start in range(0, seconds, 180):
        interval_length = min(180, seconds - interval_start)
        drop_start = rng.randint(8, 45)
        drop_end = drop_start + rng.randint(8, 55)
        drop_factor = rng.uniform(0.42, 1.03)
        reduce_after = rng.randint(3, 20) if rng.random() < 0.55 else drop_end
        has_drop = rng.random() < 0.9

        for offset in range(interval_length):
            in_drop = has_drop and drop_start <= offset < drop_end
            reduced = in_drop and offset >= drop_start + reduce_after
            targets = [bitrates[0]] + [round(rate * 0.45) for rate in bitrates[1:]] if reduced else bitrates
            link_factor = drop_factor if in_drop else 1.25
            capacity = round(nominal_demand * link_factor * rng.uniform(0.95, 1.05))
            delivery = min(1.0, capacity / sum(targets))

            for camera, (stream_id, priority) in enumerate(stream_info):
                target = targets[camera]
                received = round(target * delivery)
                available_ms = buffers[camera] + 1000 * received / target
                freeze_ms = max(0, round(1000 - available_ms))
                buffers[camera] = max(0, min(maximum_buffer, round(available_ms - 1000)))
                yield (
                    broadcast_id, stream_id, priority, interval_start + offset,
                    capacity, target, received, 1 - delivery, buffers[camera], freeze_ms,
                )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broadcasts", type=int, default=12)
    parser.add_argument("--seconds", type=int, default=300)
    parser.add_argument("--streams", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.broadcasts < 1 or args.seconds < 90 or args.streams < 2:
        parser.error("Choose at least one broadcast, 90 seconds and two streams.")

    dataset = f"history-s{args.seed}-b{args.broadcasts}-t{args.seconds}-c{args.streams}"
    destination = HISTORY_DIR / dataset
    if destination.exists():
        if (destination / "_SUCCESS").is_file():
            print(f"History already available at {destination}")
            return
        parser.error(f"{destination} exists but does not contain a completed Parquet dataset.")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("Generate telemetry history").getOrCreate()
    try:
        indexes = spark.sparkContext.parallelize(
            range(args.broadcasts),
            min(args.broadcasts, spark.sparkContext.defaultParallelism),
        )
        records = indexes.flatMap(
            lambda index: simulate_broadcast(index, dataset, args.seconds, args.streams, args.seed)
        )
        with TemporaryDirectory(prefix=".history-", dir=HISTORY_DIR) as staging:
            parquet = Path(staging) / "parquet"
            spark.createDataFrame(records, schema=SCHEMA).write.parquet(str(parquet))
            parquet.rename(destination)
        print(f"Wrote {args.broadcasts * args.seconds * args.streams:,} rows to {destination}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
