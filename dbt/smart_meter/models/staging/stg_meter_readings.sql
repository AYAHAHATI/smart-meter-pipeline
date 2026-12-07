-- =============================================================
--  stg_meter_readings : les mesures brutes, nettoyées
--  - un identifiant unique par mesure (partition Kafka + offset)
--  - colonnes calculées : retard d'arrivée, heure de la mesure
--  - aucune ligne supprimée : les anomalies restent visibles
-- =============================================================

with source as (

    select * from {{ source('raw', 'meter_readings') }}

)

select
    -- identifiant unique : la position du message dans Kafka
    kafka_partition || '-' || kafka_offset              as reading_id,

    meter_id,
    region,

    event_time,                                          -- heure de la mesure (UTC)
    date_trunc('hour', event_time)                       as event_hour,
    ingested_at,                                         -- heure d'écriture en base (UTC)

    -- retard entre la mesure et son arrivée en base
    extract(epoch from ingested_at - event_time)::int    as ingestion_lag_s,
    (ingested_at - event_time) > interval '1 minute'     as is_late,

    consumption_kwh::numeric(10, 4)                      as consumption_kwh,
    voltage_v::numeric(6, 2)                             as voltage_v,
    current_a::numeric(6, 2)                             as current_a,

    coalesce(is_anomaly, false)                          as is_anomaly,
    anomaly_type,

    kafka_partition,
    kafka_offset

from source
