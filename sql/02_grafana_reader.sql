-- =============================================================
--  Phase 5 : un utilisateur en LECTURE SEULE pour Grafana
--  Exécuté automatiquement au premier démarrage de PostgreSQL.
--  Sur une base déjà créée, le lancer une fois à la main :
--    Get-Content sql\02_grafana_reader.sql | docker exec -i postgres psql -U pipeline -d energy
-- =============================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana_reader';
    END IF;
END
$$;

-- Les schémas de dbt (Phase 4) : on les crée d'avance pour pouvoir donner les droits
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- Droit d'"entrer" dans les schémas
GRANT USAGE ON SCHEMA raw, staging, marts TO grafana_reader;

-- Droit de lire ce qui existe déjà
GRANT SELECT ON ALL TABLES IN SCHEMA raw, staging, marts TO grafana_reader;

-- ... et tout ce que "pipeline" (Spark, dbt) créera plus tard.
-- Indispensable : dbt supprime et recrée ses tables à chaque exécution.
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline IN SCHEMA raw, staging, marts
    GRANT SELECT ON TABLES TO grafana_reader;
