-- Test : is_anomaly et anomaly_type doivent être cohérents
-- (une anomalie a toujours un type, une mesure normale n'en a jamais)
-- Le test échoue s'il renvoie au moins une ligne.
select reading_id, is_anomaly, anomaly_type
from {{ ref('stg_meter_readings') }}
where is_anomaly <> (anomaly_type is not null)
