from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table
def sample_duplicates_my_project():

    trips_df = spark.read.table("sample_trips_my_project")

    duplicate_records = (
        trips_df.groupBy("tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "fare_amount")
        .agg(F.count("*").alias("record_count"))
        .filter(F.col("record_count") > 1)
    )

    return duplicate_records
