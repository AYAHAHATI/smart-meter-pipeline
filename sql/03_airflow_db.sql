-- =============================================================
--  Phase 6 : la base interne d'Airflow (historique des DAGs, tâches...)
--  Séparée de la base "energy" : Airflow y crée ses propres tables.
--  Exécuté automatiquement au premier démarrage de PostgreSQL.
--  Sur une base déjà créée, le lancer une fois à la main :
--    Get-Content sql\03_airflow_db.sql | docker exec -i postgres psql -U pipeline -d energy
-- =============================================================

SELECT 'CREATE ROLE airflow LOGIN PASSWORD ''airflow'''
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow')
\gexec

SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow')
\gexec
