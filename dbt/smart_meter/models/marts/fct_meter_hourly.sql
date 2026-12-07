-- =============================================================
--  fct_meter_hourly : consommation par compteur et par heure
--
--  Modèle INCRÉMENTAL : à chaque exécution, dbt ne recalcule que les
--  heures qui ont reçu de nouvelles mesures depuis la dernière fois.
--  On repère ces heures grâce à ingested_at (heure d'arrivée en base),
--  pas grâce à event_time : ainsi une mesure EN RETARD (ou rattrapée par
--  Spark après une panne) fait bien recalculer son heure d'origine.
--
--  Les mesures NEGATIVE_CONSUMPTION (compteur défectueux) sont exclues
--  de la consommation totale, mais comptées dans les anomalies.
-- =============================================================

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['meter_id', 'event_hour']
    )
}}

with readings as (

    select * from {{ ref('stg_meter_readings') }}

),

{% if is_incremental() %}
-- (meter_id, heure) touchés par des mesures arrivées depuis le dernier calcul.
-- Marge de 5 minutes : une transaction Spark peut être validée un peu après
-- l'heure inscrite dans ingested_at.
hours_to_refresh as (

    select distinct meter_id, event_hour
    from readings
    where ingested_at > (
        select coalesce(max(last_ingested_at), '1970-01-01') - interval '5 minutes'
        from {{ this }}
    )

),

readings_to_aggregate as (

    select r.*
    from readings r
    join hours_to_refresh h using (meter_id, event_hour)

)
{% else %}
readings_to_aggregate as (

    select * from readings

)
{% endif %}

select
    meter_id,
    event_hour,
    max(region)                                                         as region,

    count(*)                                                            as nb_readings,
    sum(consumption_kwh) filter (where consumption_kwh >= 0)            as total_kwh,
    avg(consumption_kwh) filter (where consumption_kwh >= 0)            as avg_kwh,
    max(consumption_kwh)                                                as max_kwh,

    round(avg(voltage_v), 2)                                            as avg_voltage_v,
    min(voltage_v)                                                      as min_voltage_v,
    max(voltage_v)                                                      as max_voltage_v,
    max(current_a)                                                      as max_current_a,

    count(*) filter (where is_anomaly)                                  as nb_anomalies,
    count(*) filter (where anomaly_type = 'CONSUMPTION_SPIKE')          as nb_spikes,
    count(*) filter (where anomaly_type = 'VOLTAGE_OUT_OF_RANGE')       as nb_voltage_issues,
    count(*) filter (where anomaly_type = 'NEGATIVE_CONSUMPTION')       as nb_negative,
    count(*) filter (where is_late)                                     as nb_late,

    max(ingested_at)                                                    as last_ingested_at

from readings_to_aggregate
group by meter_id, event_hour
