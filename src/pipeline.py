
from pathlib import Path
from pyspark.sql import SparkSession,  functions as F
from pyspark.sql.window import Window
from gold import (
    enrich_events,
    build_hourly_metrics,
    build_site_summary,
    build_anomaly_events,
    build_device_health
)
from quality import reconcile_counts

"""__file__ = current file location
   resolve() → Converts into an absolute path.
   parents[1] → Gives the project root directory bcz [0] gives src."""

ROOT = Path(__file__).resolve().parents[1]

RAW = ROOT / "data" / "raw" #raw data file
OUT = ROOT / "output"   #output file

spark = (
    SparkSession.builder
    .appName("IoTTelemetryAnalytics")
    .master("local[*]")
    .getOrCreate()
)

# Read raw telemetry data
raw_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(str(RAW / "telemetry.csv"))
)


#_ingested_at = When our data pipeline received/read that record.
# useful in knowing how long data takes to reach our pipeline.
bronze_df = raw_df.withColumn(
    "_ingested_at",
    F.current_timestamp()
)

# Save Bronze data in Parquet format
bronze_path = OUT / "bronze"

bronze_df.write \
    .mode("overwrite") \
    .parquet(str(bronze_path))

# Read Bronze data
bronze_df = spark.read.parquet(str(bronze_path))

# Convert columns to appropriate data types
#try_to_timestamp - converts to timestamp
# try_cast - converts to other datatypes like double str int
silver_df = (
    bronze_df
    .withColumn("event_ts", F.try_to_timestamp(F.col("event_ts")))
    .withColumn("temperature_c", F.col("temperature_c").try_cast("double"))
    .withColumn("battery_pct", F.col("battery_pct").try_cast("double"))
    .withColumn("signal_strength", F.col("signal_strength").try_cast("integer"))
)

silver_df = (
    silver_df
    .withColumn("event_id", F.trim(F.col("event_id")))
    .withColumn("device_id", F.trim(F.col("device_id")))
    .withColumn("site", F.trim(F.col("site")))
    .withColumn("status", F.upper(F.trim(F.col("status"))))
)

invalid_condition = (
    F.col("event_id").isNull() |
    (F.col("event_id") == "") |
    F.col("device_id").isNull() |
    (F.col("device_id") == "") |
    F.col("event_ts").isNull() |
    F.col("temperature_c").isNull() |
    (~F.col("temperature_c").between(-40, 125)) |
    F.col("battery_pct").isNull() |
    (~F.col("battery_pct").between(0, 100)) |
    F.col("signal_strength").isNull() |
    (~F.col("signal_strength").between(-120, 0)) |
    F.col("site").isNull() |
    (F.col("site") == "") |
    (~F.col("status").isin("OK", "ALERT"))
)

# Separate valid and rejected records
valid_df = silver_df.filter(~invalid_condition)

rejected_df = silver_df.filter(invalid_condition)

# print("Total records:", silver_df.count())
# print("Valid records:", valid_df.count())
# print("Rejected records:", rejected_df.count())

duplicate_window = Window.partitionBy("event_id").orderBy("event_ts")


silver_with_rank = valid_df.withColumn(
    "row_num",
    F.row_number().over(duplicate_window)
)

duplicate_df = silver_with_rank.filter(F.col("row_num") > 1)

valid_df = silver_with_rank.filter(F.col("row_num") == 1).drop("row_num")

# DATA QUALITY REPORT

raw_count = bronze_df.count()

counts = reconcile_counts(
    raw_count,
    valid_df,
    rejected_df,
    duplicate_df.drop("row_num")
)

print("\n========== DATA QUALITY REPORT ==========")

for name, count in counts.items():
    print(f"{name.upper()}: {count}")

print("=========================================")


# save silver data
silver_path = OUT / "silver"

valid_df.write \
    .mode("overwrite") \
    .parquet(str(silver_path / "valid"))

rejected_df.write \
    .mode("overwrite") \
    .parquet(str(silver_path / "rejected"))

duplicate_df.drop("row_num").write \
    .mode("overwrite") \
    .parquet(str(silver_path / "duplicates"))


# GOLD: Anomaly detection

enriched_df = enrich_events(valid_df)

enriched_df.show(20, truncate=False)


# GOLD: Hourly Device Metrics

hourly_metrics_df = build_hourly_metrics(enriched_df)

# save hourly metrics as Parquet
hourly_path = OUT / "gold" / "hourly_device_metrics"

hourly_metrics_df.write \
    .mode("overwrite") \
    .parquet(str(hourly_path))

# display hourly metrics
# hourly_metrics_df.show(20, truncate=False)


# GOLD: site summary

site_summary_df = build_site_summary(enriched_df)

# save site summary as Parquet
site_summary_path = OUT / "gold" / "site_summary"

site_summary_df.write \
    .mode("overwrite") \
    .parquet(str(site_summary_path))

# sisplay site summary
# site_summary_df.show(20, truncate=False)

#anomaly events
anomaly_events_df = build_anomaly_events(enriched_df)

anomaly_path = OUT / "gold" / "anomaly_events"

anomaly_events_df.write.mode("overwrite").parquet(str(anomaly_path))

# anomaly_events_df.show(20, truncate=False)

# 4. Device Health

device_health_df = build_device_health(enriched_df)

device_health_path = OUT / "gold" / "device_health"

device_health_df.write.mode("overwrite").parquet(str(device_health_path))

device_health_df.show(20, truncate=False)


""" SPARK SQL ANALYTICAL REPORTS """ 

# Register Gold DataFrames as temporary SQL views

hourly_metrics_df.createOrReplaceTempView("hourly_device_metrics")

site_summary_df.createOrReplaceTempView("site_summary")

anomaly_events_df.createOrReplaceTempView("anomaly_events")

device_health_df.createOrReplaceTempView("device_health")


# Read SQL queries from analytics_queries.sql

sql_file = ROOT / "sql" / "analytics_queries.sql"

with open(sql_file, "r", encoding="utf-8") as file:
    sql_content = file.read()


# Split the SQL file into individual queries

queries = [
    query.strip()
    for query in sql_content.split(";")
    if query.strip()
]


# Report names corresponding to the four SQL queries

report_names = [
    "devices_needing_review",
    "anomalies_by_site",
    "hourly_temperature",
    "site_daily_summary"
]


# Execute queries and save results as CSV

if len(queries) != len(report_names):
    raise ValueError(
        f"Expected {len(report_names)} SQL queries, "
        f"but found {len(queries)}"
    )


for report_name, query in zip(report_names, queries):

    report_df = spark.sql(query)

    report_path = OUT / "reports" / report_name

    report_df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_path))

    print(f"Report generated: {report_name}")

    report_df.show(20, truncate=False)


print("\n========== SQL REPORTS COMPLETED ==========")
