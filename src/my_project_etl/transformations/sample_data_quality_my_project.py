from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table
def sample_data_quality_my_project():

    trips_df = spark.read.table("sample_trips_my_project")

    quality_report = trips_df.agg(
        # Check missing values
        F.count(F.when(F.col("pickup_zip").isNull(), 1)).alias("missing_pickup_zip"),
        F.count(F.when(F.col("fare_amount").isNull(), 1)).alias("missing_fare_amount"),
        F.count(F.when(F.col("trip_distance").isNull(), 1)).alias("missing_trip_distance"),
        # Check invalid fare amounts
        F.count(F.when(F.col("fare_amount") < 0, 1)).alias("negative_fares"),
        F.count(F.when(F.col("fare_amount") == 0, 1)).alias("zero_fares"),
        # Check invalid trip distances
        F.count(F.when(F.col("trip_distance") < 0, 1)).alias("negative_distances"),
        F.count(F.when((F.col("fare_amount") == 0) & (F.col("trip_distance") > 0), 1)).alias(
            "zero_fare_with_positive_distance"
        ),
        F.count(
            F.when(
                (F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long")) / 60 > 120, 1
            )
        ).alias("unusually_long_trips"),
    )

    return quality_report
