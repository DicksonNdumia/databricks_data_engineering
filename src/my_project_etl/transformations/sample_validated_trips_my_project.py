from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table
@dp.expect_or_drop("valid_pickup_zip", "pickup_zip IS NOT NULL")
@dp.expect_or_drop("valid_fare", "fare_amount >= 0")
@dp.expect_or_drop("valid_distance", "trip_distance >= 0")
@dp.expect_or_drop("valid_trip_duration", "tpep_dropoff_datetime > tpep_pickup_datetime")
def sample_validated_trips_my_project():

    return spark.read.table("sample_trips_my_project")
