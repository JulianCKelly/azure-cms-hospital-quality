# Databricks notebook source
# Portfolio reconstruction. Use a dedicated Unity Catalog schema on Databricks.
import re
from datetime import date
from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("bronze_root", "")
dbutils.widgets.text("load_date", "")
dbutils.widgets.text("target_schema", "")
root = dbutils.widgets.get("bronze_root").rstrip("/")
day = dbutils.widgets.get("load_date")
schema = dbutils.widgets.get("target_schema")
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", schema):
    raise ValueError("target_schema must be catalog.schema")
if not root.startswith("abfss://") or date.fromisoformat(day).isoformat() != day:
    raise ValueError("Expected abfss bronze_root and ISO load_date")
path = f"{root}/cms/hospital_general_information/load_date={day}/*.csv"
raw = (spark.read.option("header", True).option("mode", "FAILFAST")
       .option("multiLine", True).csv(path))
# Keep identifier strings intact, including leading zeros.
names = [re.sub("[^a-z0-9]+", "_", c.lower()).strip("_") for c in raw.columns]
required = {"facility_id", "state", "hospital_ownership", "hospital_overall_rating"}
if len(set(names)) != len(names) or not required.issubset(names):
    raise ValueError("CMS schema drift")
src = raw.toDF(*names).select(
    F.trim("facility_id").alias("facility_id"),
    F.upper(F.trim("state")).alias("state"),
    F.trim("hospital_ownership").alias("ownership"),
    F.lower(F.trim("hospital_overall_rating")).alias("raw_rating"),
    F.lit(day).cast("date").alias("load_date"))
rating = F.col("raw_rating")
unrated = rating.isNull() | rating.isin("", "not rated", "not available")
invalid = ~unrated & ~rating.isin("1", "2", "3", "4", "5")
for key in ("facility_id", "state", "ownership"):
    invalid = invalid | F.col(key).isNull() | (F.col(key) == "")
if not src.take(1) or src.filter(invalid).take(1):
    raise ValueError("Empty input, missing dimension or unexpected rating")
batch = (src.withColumn("rating", F.when(~unrated, rating.cast("int")))
         .drop("raw_rating").distinct())
if batch.groupBy("facility_id").count().where("count > 1").take(1):
    raise ValueError("Conflicting same-day rows")
# COMMAND ----------
table = f"{schema}.cms_hospitals_silver"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} (
  facility_id STRING NOT NULL, state STRING NOT NULL, ownership STRING NOT NULL,
  load_date DATE NOT NULL, rating INT
) USING DELTA""")
existing = spark.table(table)
if existing.groupBy("facility_id").count().where("count > 1").take(1):
    raise ValueError("Target already has duplicate keys")
conflict = (batch.alias("n").join(existing.alias("s"), ["facility_id", "load_date"])
            .where("n.state <> s.state OR n.ownership <> s.ownership OR NOT (n.rating <=> s.rating)"))
if conflict.take(1):
    raise ValueError("Resolve same-date corrections before replay")
(DeltaTable.forName(spark, table).alias("s")
 .merge(batch.alias("n"), "s.facility_id = n.facility_id")
 .whenMatchedUpdateAll(condition="n.load_date > s.load_date")
 .whenNotMatchedInsertAll().execute())
spark.table(table).selectExpr("count(*) as facilities", "count(rating) as rated",
                              "count(*)-count(rating) as unrated").show()
