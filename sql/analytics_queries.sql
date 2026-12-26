
-- 1. devices needing review
-- identifies devices classified as Warning or Critical

select
    device_id,
    total_events,
    avg_temperature_c,
    max_temperature_c,
    avg_battery_pct,
    min_battery_pct,
    avg_signal_strength,
    anomaly_count,
    health_status
from device_health
where health_status <> 'Healthy'
order by anomaly_count desc, device_id;


-- 2. anomaly events by site
-- identifies sites generating the highest number of anomalies

select
    site,
    count(*) as anomaly_events
from anomaly_events
group by site
order by anomaly_events desc;


-- 3. average temperature by hour and site
-- calculates event-weighted average temperature
-- using the hourly device metrics dataset

select
    event_hour,
    site,
    sum(avg_temperature_c * event_count) /
        sum(event_count) as avg_temperature_c
from hourly_device_metrics
group by
    event_hour,
    site
order by
    event_hour,
    site;


-- 4. daily site-level operational summary
-- provides daily operational metrics for every site

select
    event_date,
    site,
    event_count,
    active_devices,
    anomaly_count,
    avg_temperature_c,
    avg_battery_pct
from site_summary
order by
    event_date,
    site;
