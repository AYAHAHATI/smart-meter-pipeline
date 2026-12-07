-- =============================================================
--  dim_meters : un compteur = une ligne, avec son profil
--  Statut : "OK", "A SURVEILLER" (beaucoup d'anomalies) ou
--  "SILENCIEUX" (plus aucune mesure depuis 5 minutes)
-- =============================================================

with stats as (

    select
        meter_id,
        max(region)                              as region,
        min(event_time)                          as first_reading_at,
        max(event_time)                          as last_reading_at,
        count(*)                                 as nb_readings,
        avg(consumption_kwh) filter (where consumption_kwh >= 0)
                                                 as avg_kwh,
        count(*) filter (where is_anomaly)       as nb_anomalies
    from {{ ref('stg_meter_readings') }}
    group by meter_id

)

select
    meter_id,
    region,
    first_reading_at,
    last_reading_at,
    nb_readings,
    round(avg_kwh, 4)                                       as avg_kwh,
    -- puissance moyenne du foyer : une mesure = 15 minutes -> x4 pour des kW
    round(avg_kwh * 4, 2)                                   as avg_power_kw,
    nb_anomalies,
    round(100.0 * nb_anomalies / nb_readings, 2)            as anomaly_rate_pct,
    case
        when last_reading_at < (select max(last_reading_at) from stats) - interval '5 minutes'
            then 'SILENCIEUX'
        when 100.0 * nb_anomalies / nb_readings > 6
            then 'A SURVEILLER'
        else 'OK'
    end                                                     as status
from stats
