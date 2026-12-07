-- Test : le modèle incrémental ne perd ni ne double aucune mesure.
-- Pour chaque (compteur, heure), nb_readings doit être égal au nombre de
-- lignes en staging... en ne comptant que les mesures que dbt a pu voir
-- (arrivées avant le dernier calcul) : Spark continue d'écrire pendant le test.
-- Niveau "warn" : un lot Spark validé pile pendant dbt peut créer un écart
-- passager, corrigé automatiquement à l'exécution suivante.
{{ config(severity='warn') }}

with seen as (

    select max(last_ingested_at) as max_seen from {{ ref('fct_meter_hourly') }}

),

staging as (

    select meter_id, event_hour, count(*) as nb
    from {{ ref('stg_meter_readings') }}, seen
    where ingested_at <= seen.max_seen
    group by meter_id, event_hour

)

select
    coalesce(s.meter_id, h.meter_id)        as meter_id,
    coalesce(s.event_hour, h.event_hour)    as event_hour,
    s.nb                                    as staging_count,
    h.nb_readings                           as hourly_count
from staging s
full outer join {{ ref('fct_meter_hourly') }} h using (meter_id, event_hour)
where s.nb is distinct from h.nb_readings
