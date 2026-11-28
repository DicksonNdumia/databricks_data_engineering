from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table
def sample_zones_my_project():

    trips_df = spark.read.table("sample_validated_trips_my_project")

    # Count missing values in important columns
    trips_df.select(
        F.count(F.when(F.col("pickup_zip").isNull(), 1)).alias("missing_pickup_zip"),
        F.count(F.when(F.col("fare_amount").isNull(), 1)).alias("missing_fare_amount"),
        F.count(F.when(F.col("trip_distance").isNull(), 1)).alias("missing_trip_distance"),
    ).show()

    # Aggregate trips by pickup ZIP code
    result_df = trips_df.groupBy(F.col("pickup_zip")).agg(
        F.sum("fare_amount").alias("total_fare"), F.count("*").alias("trip_count")
    )

    return result_df
