# Phase 4 : transformations avec dbt

dbt lit la table brute `raw.meter_readings` (remplie par Spark) et construit
des tables prêtes à l'analyse dans PostgreSQL.

```
raw.meter_readings            (Spark, temps réel)
      │
      ▼
staging.stg_meter_readings    vue : nettoyage, identifiant unique, retard d'arrivée
      │
      ├──► marts.dim_meters          un compteur par ligne + statut (OK / A SURVEILLER / SILENCIEUX)
      ├──► marts.fct_meter_hourly    consommation par compteur et par heure (INCRÉMENTAL)
      │         └──► marts.fct_region_hourly   consommation par ville et par heure
      └──► marts.fct_anomalies       une ligne par anomalie, avec sa gravité
```

## Installation (une seule fois)

Depuis le dossier du projet, dans PowerShell :

```powershell
py -3.11 -m venv .venv-dbt
.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
```

## Utilisation

Les conteneurs doivent tourner (`docker compose up -d`). Puis :

```powershell
cd dbt\smart_meter
..\..\.venv-dbt\Scripts\dbt.exe debug --profiles-dir .            # teste la connexion
..\..\.venv-dbt\Scripts\dbt.exe build --profiles-dir .            # construit les modèles + lance les tests
..\..\.venv-dbt\Scripts\dbt.exe source freshness --profiles-dir . # Spark écrit-il toujours ?
```

`dbt build --full-refresh` reconstruit `fct_meter_hourly` depuis zéro.

Documentation et graphe des modèles :

```powershell
..\..\.venv-dbt\Scripts\dbt.exe docs generate --profiles-dir .
..\..\.venv-dbt\Scripts\dbt.exe docs serve --profiles-dir . --port 8081
```

## Points importants

- **Modèle incrémental et messages en retard.** `fct_meter_hourly` ne recalcule
  que les heures ayant reçu de nouvelles mesures. Ces heures sont repérées par
  `ingested_at` (arrivée en base) et non par `event_time` : une mesure en retard,
  ou rattrapée par Spark après une panne, fait recalculer son heure d'origine.
- **Consommation négative** (compteur défectueux) : exclue de `total_kwh`, mais
  comptée dans `nb_anomalies`.
- **Tests** : unicité, valeurs acceptées, relations entre tables, cohérence
  `is_anomaly` / `anomaly_type`, et un test qui vérifie que le modèle
  incrémental ne perd ni ne double aucune mesure (`assert_hourly_matches_raw`).
- **Fraîcheur** : `dbt source freshness` avertit si Spark n'a rien écrit depuis
  5 minutes, et échoue après 30 minutes.
