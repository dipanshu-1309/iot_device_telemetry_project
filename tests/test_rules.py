
from pathlib import Path

import pytest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.quality import reconcile_counts
from src.gold import enrich_events

# SPARK FIXTURE

@pytest.fixture(scope="session")
def spark():

    spark = (
        SparkSession.builder
        .appName("IoTTelemetryTests")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    yield spark

    spark.stop()


# ============================================================
# PROJECT PATHS
# ============================================================

ROOT = Path(__file__).resolve().parents[1]

RAW_PATH = ROOT / "data" / "raw" / "telemetry.csv"
OUTPUT_PATH = ROOT / "output"


def read_report(spark, report_name):

    report_path = OUTPUT_PATH / "reports" / report_name

    assert report_path.exists(), (
        f"Report directory missing: {report_name}"
    )

    csv_files = list(report_path.glob("part-*.csv"))

    assert csv_files, (
        f"No CSV output found for: {report_name}"
    )

    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(str(report_path))
    )

# TEST 1: ACTUAL RECORD RECONCILIATION

def test_actual_record_reconciliation(spark):

    raw_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .load(str(RAW_PATH))
    )

    valid_df = spark.read.parquet(
        str(OUTPUT_PATH / "silver" / "valid")
    )

    rejected_df = spark.read.parquet(
        str(OUTPUT_PATH / "silver" / "rejected")
    )

    duplicate_df = spark.read.parquet(
        str(OUTPUT_PATH / "silver" / "duplicates")
    )

    counts = reconcile_counts(
        raw_df.count(),
        valid_df,
        rejected_df,
        duplicate_df
    )

    assert counts["raw"] == (
        counts["valid"]
        + counts["rejected"]
        + counts["duplicates"]
    )

# TEST 2: NO DUPLICATE EVENT IDs IN VALID DATA

def test_no_duplicate_event_ids(spark):

    valid_df = spark.read.parquet(
        str(OUTPUT_PATH / "silver" / "valid")
    )

    duplicates = (
        valid_df
        .groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
    )

    assert duplicates.count() == 0

# TEST 3: VALID RECORDS FOLLOW QUALITY RULES

def test_valid_records_follow_quality_rules(spark):

    valid_df = spark.read.parquet(
        str(OUTPUT_PATH / "silver" / "valid")
    )

    invalid_condition = (
        F.col("event_id").isNull()
        | (F.col("event_id") == "")
        | F.col("device_id").isNull()
        | (F.col("device_id") == "")
        | F.col("event_ts").isNull()
        | F.col("temperature_c").isNull()
        | (~F.col("temperature_c").between(-40, 125))
        | F.col("battery_pct").isNull()
        | (~F.col("battery_pct").between(0, 100))
        | F.col("signal_strength").isNull()
        | (~F.col("signal_strength").between(-120, 0))
        | F.col("site").isNull()
        | (F.col("site") == "")
        | (~F.col("status").isin("OK", "ALERT"))
    )

    invalid_records = valid_df.filter(invalid_condition)

    assert invalid_records.count() == 0


# TEST 4: ACTUAL ANOMALY DETECTION


def test_actual_anomaly_detection(spark):

    valid_df = spark.read.parquet(
        str(OUTPUT_PATH / "silver" / "valid")
    )

    actual_anomalies = spark.read.parquet(
        str(OUTPUT_PATH / "gold" / "anomaly_events")
    )

    enriched_df = enrich_events(valid_df)

    expected_anomalies = (
        enriched_df
        .filter(F.col("is_anomaly") == True)
        .select("event_id")
        .distinct()
    )

    actual_anomalies = (
        actual_anomalies
        .select("event_id")
        .distinct()
    )

    missing = expected_anomalies.join(
        actual_anomalies,
        on="event_id",
        how="left_anti"
    )

    unexpected = actual_anomalies.join(
        expected_anomalies,
        on="event_id",
        how="left_anti"
    )

    assert missing.count() == 0
    assert unexpected.count() == 0


# TEST 5: ALL FOUR GOLD DATASETS EXIST AND CONTAIN DATA

def test_gold_datasets(spark):

    gold_datasets = [
        "hourly_device_metrics",
        "site_summary",
        "anomaly_events",
        "device_health"
    ]

    for dataset in gold_datasets:

        df = spark.read.parquet(
            str(OUTPUT_PATH / "gold" / dataset)
        )

        assert df.count() > 0, (
            f"{dataset} contains no records"
        )


# TEST 6: DEVICES NEEDING REVIEW SQL REPORT


def test_devices_needing_review_report(spark):

    device_health_df = spark.read.parquet(
        str(OUTPUT_PATH / "gold" / "device_health")
    )

    actual_report = read_report(
        spark,
        "devices_needing_review"
    )

    expected_devices = (
        device_health_df
        .filter(F.col("health_status") != "Healthy")
        .select("device_id")
    )

    actual_devices = actual_report.select("device_id")

    # Every reported device must actually need attention.

    healthy_devices = actual_report.filter(
        F.col("health_status") == "Healthy"
    )

    assert healthy_devices.count() == 0

    # No devices should be missing or unexpectedly included.

    missing = expected_devices.join(
        actual_devices,
        on="device_id",
        how="left_anti"
    )

    unexpected = actual_devices.join(
        expected_devices,
        on="device_id",
        how="left_anti"
    )

    assert missing.count() == 0
    assert unexpected.count() == 0

# TEST 7: ANOMALIES BY SITE SQL REPORT

def test_anomalies_by_site_report(spark):

    anomaly_events_df = spark.read.parquet(
        str(OUTPUT_PATH / "gold" / "anomaly_events")
    )

    actual_report = read_report(
        spark,
        "anomalies_by_site"
    )

    # Calculate expected site-level anomaly counts
    # from the actual Gold anomaly dataset.

    expected_report = (
        anomaly_events_df
        .groupBy("site")
        .agg(
            F.count("*").alias("anomaly_events")
        )
    )

    expected = {
        row["site"]: row["anomaly_events"]
        for row in expected_report.collect()
    }

    actual = {
        row["site"]: row["anomaly_events"]
        for row in actual_report.collect()
    }

    assert actual == expected


# TEST 8: HOURLY TEMPERATURE SQL REPORT

def test_hourly_temperature_report(spark):

    hourly_metrics_df = spark.read.parquet(
        str(OUTPUT_PATH / "gold" / "hourly_device_metrics")
    )

    actual_report = read_report(
        spark,
        "hourly_temperature"
    )

    # Recalculate the event-weighted average temperature
    # using the actual hourly device metrics.

    expected_report = (
        hourly_metrics_df
        .groupBy("event_hour", "site")
        .agg(
            (
                F.sum(
                    F.col("avg_temperature_c")
                    * F.col("event_count")
                )
                / F.sum("event_count")
            ).alias("avg_temperature_c")
        )
    )

    expected = {
        (
            str(row["event_hour"]),
            row["site"]
        ): row["avg_temperature_c"]

        for row in expected_report.collect()
    }

    actual = {
        (
            str(row["event_hour"]),
            row["site"]
        ): row["avg_temperature_c"]

        for row in actual_report.collect()
    }

    assert actual.keys() == expected.keys()

    for key in expected:

        assert actual[key] == pytest.approx(
            expected[key],
            rel=1e-6
        )

# TEST 9: DAILY SITE SUMMARY SQL REPORT

def test_site_daily_summary_report(spark):

    site_summary_df = spark.read.parquet(
        str(OUTPUT_PATH / "gold" / "site_summary")
    )

    actual_report = read_report(
        spark,
        "site_daily_summary"
    )

    expected = {
        (
            str(row["event_date"]),
            row["site"]
        ): row

        for row in site_summary_df.collect()
    }

    actual = {
        (
            str(row["event_date"]),
            row["site"]
        ): row

        for row in actual_report.collect()
    }

    assert actual.keys() == expected.keys()

    exact_columns = [
        "event_count",
        "active_devices",
        "anomaly_count"
    ]

    approximate_columns = [
        "avg_temperature_c",
        "avg_battery_pct"
    ]

    for key in expected:

        expected_row = expected[key]
        actual_row = actual[key]

        # Compare integer/count metrics exactly.

        for column in exact_columns:

            assert actual_row[column] == expected_row[column], (
                f"{column} mismatch for {key}"
            )

        # Compare floating-point averages with tolerance.

        for column in approximate_columns:

            assert actual_row[column] == pytest.approx(
                expected_row[column],
                rel=1e-6
            )
