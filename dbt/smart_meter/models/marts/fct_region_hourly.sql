-- =============================================================
--  fct_region_hourly : consommation par ville et par heure
--  Construit à partir de fct_meter_hourly (déjà agrégé = rapide)
-- =============================================================

select
    region,
    event_hour,

    count(distinct meter_id)                       as nb_active_meters,
    sum(nb_readings)                               as nb_readings,
    sum(total_kwh)                                 as total_kwh,
    round(sum(total_kwh) / count(distinct meter_id), 4)
                                                   as avg_kwh_per_meter,
    round(avg(avg_voltage_v), 2)                   as avg_voltage_v,

    sum(nb_anomalies)                              as nb_anomalies,
    round(100.0 * sum(nb_anomalies) / sum(nb_readings), 2)
                                                   as anomaly_rate_pct,
    sum(nb_late)                                   as nb_late

from {{ ref('fct_meter_hourly') }}
group by region, event_hour
