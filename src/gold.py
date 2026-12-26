
from pyspark.sql import functions as F

#takes that DataFrame and adds 4 new columns

"""  different withColumns reasons ----> 
 "event_date": converts to date for daily analysis
     "event_hour": extracts hourly patterns
     "is_anomaly": true/false (depending on anomaly)
     "anomaly_reason": gives anomaly reports
"""
def enrich_events(valid_df):

    enriched_df = (
        valid_df.withColumn(    
            "event_date",
            F.to_date("event_ts")
        )
        .withColumn(   
            "event_hour",
            F.date_trunc("hour", F.col("event_ts"))
        )
        .withColumn(
            "is_anomaly",
            (
                (F.col("temperature_c") >= 80) |
                (F.col("battery_pct") <= 15) |
                (F.col("signal_strength") <= -100)
            )
        )
        
        .withColumn(  #anomaly reports
            "anomaly_reason",  
            F.concat_ws(
                "; ",
                F.when(
                    F.col("temperature_c") >= 80,
                    "high_temperature"
                ),
                F.when(
                    F.col("battery_pct") <= 15,
                    "low_battery"
                ),
                F.when(
                    F.col("signal_strength") <= -100,
                    "weak_signal"
                )
            )
        )
    )

    return enriched_df


"""grouping and aggregating inorder to get a round-off result for the enriched datafrome
(basically 1 record for 1 device_id )"""
def build_hourly_metrics(enriched_df):

    hourly_metrics_df = (
        enriched_df
        .groupBy(
            "event_date",
            "event_hour",
            "site",
            "device_id"
        )

        .agg(
            F.count("*").alias("event_count"),

            F.avg("temperature_c").alias("avg_temperature_c"),

            F.max("temperature_c").alias("max_temperature_c"),

            F.avg("battery_pct").alias("avg_battery_pct"),

            F.min("battery_pct").alias("min_battery_pct"),

            F.avg("signal_strength").alias("avg_signal_strength"),

            F.sum(
                F.col("is_anomaly").cast("int")
            ).alias("anomaly_count")
        )
    )

    return hourly_metrics_df


def build_site_summary(enriched_df):

    site_summary_df = (
        enriched_df
        .groupBy(
            "event_date",
            "site"
        )

        .agg(
            F.count("*").alias("event_count"), #counts all valid telemetry events by that site on that date

            F.countDistinct("device_id").alias("active_devices"), # counts unique device IDs

            F.sum(
                F.col("is_anomaly").cast("int")
            ).alias("anomaly_count"), #counts all anomalous events at that site.

            F.avg("temperature_c").alias("avg_temperature_c"),

            F.avg("battery_pct").alias("avg_battery_pct")
        )
    )

    return site_summary_df


def build_anomaly_events(enriched_df):

    anomaly_events_df = (
        enriched_df
        .filter(F.col("is_anomaly") == True)
        .select(
            "event_id",
            "device_id",
            "event_ts",
            "event_date",
            "event_hour",
            "site",
            "temperature_c",
            "battery_pct",
            "signal_strength",
            "is_anomaly",
            "anomaly_reason"
        )
    )

    return anomaly_events_df

def build_device_health(enriched_df):

    device_health_df = (
        enriched_df
        .groupBy("device_id") #output will contain one row per device.
        .agg(
            F.count("*").alias("total_events"),
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.max("temperature_c").alias("max_temperature_c"),
            F.avg("battery_pct").alias("avg_battery_pct"),
            F.min("battery_pct").alias("min_battery_pct"),
            F.avg("signal_strength").alias("avg_signal_strength"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count")
        )
        .withColumn(
            "health_status",
            F.when(
                (F.col("min_battery_pct") <= 10) |
                (F.col("max_temperature_c") >= 90) |
                (F.col("avg_signal_strength") <= -110),
                "Critical"
            )
            .when(
                (F.col("min_battery_pct") <= 20) |
                (F.col("max_temperature_c") >= 80) |
                (F.col("avg_signal_strength") <= -100) |
                (F.col("anomaly_count") > 0),
                "Warning"
            )
            .otherwise("Healthy")
        )
    )

    return device_health_df