-- =============================================================
--  fct_anomalies : la liste des anomalies, avec leur gravité
--  et l'écart par rapport à la normale du compteur
-- =============================================================

with anomalies as (

    select * from {{ ref('stg_meter_readings') }}
    where is_anomaly

),

meters as (

    select meter_id, avg_kwh from {{ ref('dim_meters') }}

)

select
    a.reading_id,
    a.meter_id,
    a.region,
    a.event_time,
    a.event_hour,
    a.anomaly_type,
    a.consumption_kwh,
    a.voltage_v,
    a.current_a,
    m.avg_kwh                                                   as meter_avg_kwh,
    -- combien de fois la consommation habituelle du compteur
    case when a.anomaly_type = 'CONSUMPTION_SPIKE' and m.avg_kwh > 0
         then round(a.consumption_kwh / m.avg_kwh, 1) end       as spike_ratio,
    -- gravité : une tension hors norme peut abîmer les appareils
    case
        when a.anomaly_type = 'VOLTAGE_OUT_OF_RANGE'
             and (a.voltage_v < 195 or a.voltage_v > 262)       then 'CRITIQUE'
        when a.anomaly_type = 'VOLTAGE_OUT_OF_RANGE'            then 'ELEVEE'
        when a.anomaly_type = 'NEGATIVE_CONSUMPTION'            then 'ELEVEE'
        else 'MOYENNE'
    end                                                         as severity,
    a.is_late,
    a.ingested_at
from anomalies a
left join meters m using (meter_id)
