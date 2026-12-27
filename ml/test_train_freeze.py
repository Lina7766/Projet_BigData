import unittest

from pyspark.sql import SparkSession

from train_freeze import make_examples, split_broadcasts


class FreezePredictionTest(unittest.TestCase):
    def test_broadcast_split_is_disjoint_and_repeatable(self):
        broadcasts = [f"direct-{number}" for number in range(12)]
        train, test = split_broadcasts(broadcasts, seed=42)
        self.assertEqual((len(train), len(test)), (9, 3))
        self.assertFalse(set(train) & set(test))
        self.assertEqual(set(train) | set(test), set(broadcasts))
        self.assertEqual((train, test), split_broadcasts(reversed(broadcasts), seed=42))

    def test_future_freeze_changes_the_label_without_entering_features(self):
        spark = SparkSession.builder.appName("Freeze prediction window test").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        try:
            readings = spark.createDataFrame(
                [
                    ("replay", camera, second, 1 if second == 35 else 1000 + second,
                     1000, 800, 0.2,
                     {33: 300, 34: 300, 35: 400}.get(second, 0) if camera == "cam-1"
                     else 999 if camera == "cam-2" and second == 35 else 0)
                    for camera in ("cam-1", "cam-2")
                    for second in range(70)
                ],
                "broadcast_id STRING, stream_id STRING, elapsed_s INT, buffer_ms INT, "
                "target_kbps INT, received_kbps INT, packet_loss_ratio DOUBLE, freeze_ms INT",
            )
            examples = {
                (row.stream_id, row.elapsed_s): row
                for row in make_examples(readings).where("elapsed_s IN (4, 5, 35, 39, 40)").collect()
            }
            self.assertEqual(examples["cam-1", 4].label, 0)
            self.assertEqual(examples["cam-1", 5].label, 1)
            self.assertEqual(examples["cam-1", 5].buffer_min_ms, 1000)
            self.assertEqual(examples["cam-1", 5].buffer_mean_ms, 1002.5)
            self.assertEqual(examples["cam-2", 5].label, 0)
            self.assertEqual(examples["cam-1", 35].label, 0)
            self.assertIn(("cam-1", 39), examples)
            self.assertNotIn(("cam-1", 40), examples)
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
