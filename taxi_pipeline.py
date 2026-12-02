# Databricks notebook source
df = spark.table("samples.nyctaxi.trips")
display(df.limit(5))
df.printSchema()

# COMMAND ----------

df = spark.table("samples.nyctaxi.trips")

df.write.mode("overwrite").saveAsTable("workspace.default.taxi_bronze")

print("Saved rows:", spark.table("workspace.default.taxi_bronze").count())

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("workspace.default.taxi_bronze")

silver = (
    bronze.dropDuplicates()
    .dropna()
    .filter((F.col("fare_amount") > 0) & (F.col("trip_distance") > 0))
    .withColumn(
        "trip_minutes",
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60,
    )
    .filter(F.col("trip_minutes") > 0)
)

silver.write.mode("overwrite").saveAsTable("workspace.default.taxi_silver")

print("Bronze rows:", bronze.count())
print("Silver rows:", spark.table("workspace.default.taxi_silver").count())

# COMMAND ----------

from pyspark.sql import functions as F

silver = spark.table("workspace.default.taxi_silver")

checks = {
    "silver has rows": silver.count() > 0,
    "no null fares": silver.filter(F.col("fare_amount").isNull()).count() == 0,
    "fare is positive": silver.filter(F.col("fare_amount") <= 0).count() == 0,
    "distance is positive": silver.filter(F.col("trip_distance") <= 0).count() == 0,
    "trip minutes positive": silver.filter(F.col("trip_minutes") <= 0).count() == 0,
}

for name, passed in checks.items():
    print("PASS" if passed else "FAIL", "-", name)

failed = [name for name, passed in checks.items() if not passed]
if failed:
    raise Exception(f"Quality checks failed: {failed}")

print("All quality checks passed")

# COMMAND ----------

from pyspark.sql import functions as F

silver = spark.table("workspace.default.taxi_silver")

gold_zip = (
    silver.groupBy("pickup_zip")
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
        F.round(F.avg("trip_minutes"), 1).alias("avg_minutes"),
    )
    .orderBy(F.desc("total_trips"))
)
gold_zip.write.mode("overwrite").saveAsTable("workspace.default.taxi_gold_by_zip")

gold_hour = (
    silver.withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .groupBy("pickup_hour")
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    )
    .orderBy("pickup_hour")
)
gold_hour.write.mode("overwrite").saveAsTable("workspace.default.taxi_gold_by_hour")

display(gold_zip.limit(10))
display(gold_hour)
