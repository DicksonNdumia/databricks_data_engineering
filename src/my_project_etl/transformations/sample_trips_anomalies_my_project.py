from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table
def sample_trips_anomalies_my_project():

    trips_df = spark.read.table("sample_validated_trips_my_project")

    result_df = trips_df.withColumn(
        "trip_duration_minutes",
        F.round((F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long")) / 60, 2),
    )

    result_df = result_df.withColumn(
        "trip_status", F.when(F.col("trip_duration_minutes") > 120, "SUSPICIOUS").otherwise("NORMAL")
    )

    result_df = result_df.withColumn(
        "trip_status",
        F.when(F.col("trip_duration_minutes") <= 120, "NORMAL")
        .when(F.col("trip_duration_minutes") <= 720, "LONG_TRIP")
        .when(F.col("trip_duration_minutes") <= 1380, "VERY_LONG_TRIP")
        .otherwise("EXTREMELY_LONG"),
    )

    return result_df
