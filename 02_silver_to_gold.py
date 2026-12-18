# Databricks notebook source
# Portfolio reconstruction. Run only after a successful silver job.
import re

dbutils.widgets.text("target_schema", "")
schema = dbutils.widgets.get("target_schema")
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", schema):
    raise ValueError("target_schema must be catalog.schema")
silver = f"{schema}.cms_hospitals_silver"
version = spark.sql(f"DESCRIBE HISTORY {silver} LIMIT 1").first()["version"]
source = f"{silver} VERSION AS OF {int(version)}"
totals = spark.sql(f"""SELECT COUNT(*) AS n, COUNT(DISTINCT facility_id) AS ids,
                      COUNT(rating) AS rated FROM {source}""").first()
if not totals.n or totals.n != totals.ids:
    raise ValueError("Missing or non-unique facility keys")
for dimension in ("state", "ownership"):
    target = f"{schema}.cms_hospitals_by_{dimension}"
    spark.sql(f"""CREATE OR REPLACE TABLE {target} USING DELTA AS
        SELECT {dimension}, COUNT(*) AS facilities, COUNT(rating) AS rated,
               COUNT(*)-COUNT(rating) AS unrated, ROUND(AVG(rating),2) AS mean_rating,
               ROUND(100.0 * SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END)
                 / NULLIF(COUNT(rating),0),2) AS pct_rated_4_or_5,
               {int(version)} AS silver_version
        FROM {source} GROUP BY {dimension}""")
    check = spark.sql(f"SELECT SUM(facilities) AS n, SUM(rated) AS rated FROM {target}").first()
    if (check.n, check.rated) != (totals.n, totals.rated):
        raise ValueError(f"Reconciliation failed for {dimension}")
