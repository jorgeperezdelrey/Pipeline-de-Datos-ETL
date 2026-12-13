"""Exercise the actual Spark transformations on a small synthetic batch."""

from decimal import Decimal
from pathlib import Path
import unittest

from pyspark.sql import SparkSession, functions as F

from src.etl.transform import bronze_to_silver, build_agg_daily_demand, build_fact_trips


class TaxiTransformationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("synthetic-taxi-trips")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")
        fixture = Path(__file__).parent / "fixtures" / "trips.csv"
        cls.raw = (
            spark.read.option("header", "true")
            .csv(fixture.resolve().as_uri())
            .withColumn("source_file", F.input_file_name())
        )
        cls.silver = bronze_to_silver(cls.raw).cache()
        cls.addClassCleanup(cls.silver.unpersist)

    def test_silver_filters_bad_rows_and_removes_duplicate(self):
        self.assertEqual(self.raw.count(), 5)
        rows = self.silver.orderBy("pickup_datetime").collect()
        self.assertEqual([r.dropoff_location_id for r in rows], [102, 103])
        self.assertEqual([r.trip_duration_minutes for r in rows], [10.0, 20.0])
        self.assertEqual([r.average_speed_mph for r in rows], [12.0, 12.0])

    def test_gold_keeps_trip_amounts_and_aggregates_by_day_and_zone(self):
        facts = build_fact_trips(self.silver).orderBy("pickup_datetime").collect()
        self.assertEqual([r.total_amount for r in facts], [Decimal("14.50"), Decimal("21.50")])
        self.assertTrue(all(r.tip_amount is None for r in facts))
        daily = build_agg_daily_demand(self.silver).collect()
        self.assertEqual(len(daily), 1)
        row = daily[0]
        self.assertEqual((row.date_key, row.pickup_location_id), (20240103, 101))
        self.assertEqual((row.total_trips, row.total_passengers), (2, 3))
        self.assertEqual(row.total_revenue, Decimal("36.00"))
        self.assertEqual(row.total_distance, Decimal("6.000"))
        self.assertEqual(row.average_trip_duration_minutes, Decimal("15.00"))


if __name__ == "__main__":
    unittest.main()
