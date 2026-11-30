-- =============================================================
-- Exécuté automatiquement au PREMIER démarrage de PostgreSQL
-- =============================================================

-- Schéma "raw" : les données brutes écrites par Spark
CREATE SCHEMA IF NOT EXISTS raw;

-- Une ligne = une mesure envoyée par un compteur intelligent
CREATE TABLE IF NOT EXISTS raw.meter_readings (
    meter_id         VARCHAR(20)    NOT NULL,
    event_time       TIMESTAMP      NOT NULL,
    consumption_kwh  NUMERIC(10,4),
    voltage_v        NUMERIC(6,2),
    current_a        NUMERIC(6,2),
    region           VARCHAR(50),
    is_anomaly       BOOLEAN        DEFAULT FALSE,
    anomaly_type     VARCHAR(50),
    kafka_partition  INT,
    kafka_offset     BIGINT,
    ingested_at      TIMESTAMP      DEFAULT NOW(),
    CONSTRAINT uq_kafka_message UNIQUE (kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_readings_meter_time
    ON raw.meter_readings (meter_id, event_time);