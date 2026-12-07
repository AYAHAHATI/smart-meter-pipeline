# Pipeline temps réel : compteurs intelligents

50 compteurs électriques simulés envoient une mesure par seconde. Les mesures
traversent un pipeline de données complet, jusqu'à un tableau de bord mis à
jour en direct.

```
 simulateur Python ──► Kafka ──► Spark Structured Streaming ──► PostgreSQL (raw)
  (Phase 2)          (Phase 1)    validation + anomalies          │
                                  écriture idempotente (Phase 3)  ▼
                                                        dbt : staging + marts (Phase 4)
                         Airflow (Phase 6) ──lance──►   toutes les 2 minutes
                         + rapport quotidien CSV                  │
                                                                  ▼
                                                        Grafana (Phase 5)
```

| Service | Adresse | Rôle |
|---|---|---|
| Kafka | `localhost:9092` | reçoit les mesures (topic `meter-readings`, 3 partitions) |
| Kafka UI | http://localhost:8085 | voir les messages dans Kafka |
| PostgreSQL | `localhost:5432` (pipeline / pipeline) | base `energy` : schémas `raw`, `staging`, `marts` ; base `airflow` |
| Spark | conteneur `spark` | Kafka → PostgreSQL en continu |
| Airflow | http://localhost:8080 (sans mot de passe) | lance dbt et le rapport quotidien |
| Grafana | http://localhost:3000 (admin / admin) | tableau de bord, consultable aussi sans se connecter |

## Démarrage

```powershell
docker compose up -d --build
```

```powershell
.venv\Scripts\python.exe producer\meter_producer.py
```

Ouvrir ensuite http://localhost:3000 : le tableau de bord « Compteurs
intelligents - temps réel » s'affiche directement et se rafraîchit toutes les 10 s.

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `producer/` | simulateur de compteurs (environ 3 % d'anomalies, 2 % de messages en retard) |
| `spark/` | `stream_processor.py` (le traitement), plus les étapes d'apprentissage 3.3 et 3.4 |
| `sql/` | tables brutes, utilisateur en lecture seule de Grafana, base d'Airflow |
| `dbt/` | modèles et tests dbt, voir [dbt/README.md](dbt/README.md) |
| `airflow/` | image Airflow (avec dbt) et DAGs |
| `grafana/` | source de données et tableau de bord, créés automatiquement au démarrage |
| `scripts/` | tests de résilience : panne de Spark, rejeu complet du topic |
| `reports/` | rapports CSV quotidiens écrits par Airflow (non versionnés) |

## Phase 5 : tableau de bord

- **Grafana en lecture seule.** Grafana se connecte avec l'utilisateur
  `grafana_reader`, qui ne peut que lire (`sql/02_grafana_reader.sql`).
  Les `DEFAULT PRIVILEGES` lui donnent aussi accès aux tables que dbt
  recrée à chaque exécution.
- **Tableau de bord versionné.** Le tableau de bord est le fichier
  `grafana/dashboards/smart_meter.json`, généré par `grafana/make_dashboard.py`.
  Pour le modifier, changer le script puis le relancer : Grafana relit le
  fichier toutes les 30 secondes.
- **Deux niveaux de fraîcheur.** Les indicateurs « temps réel » (mesures par
  minute, fraîcheur, courbes) lisent `raw` et `staging`, avec un décalage
  d'environ 10 secondes. Les synthèses (par ville, anomalies, compteurs)
  lisent les tables `marts`, avec jusqu'à 2 minutes de décalage.

## Phase 6 : orchestration avec Airflow

Airflow tourne dans 4 conteneurs construits à partir de la même image
(`airflow/Dockerfile`) :

| Conteneur | Rôle |
|---|---|
| `airflow-init` | prépare la base interne `airflow`, puis s'arrête |
| `airflow-apiserver` | l'interface web et l'API (port 8080) |
| `airflow-scheduler` | décide quand lancer chaque tâche, et l'exécute (LocalExecutor) |
| `airflow-dag-processor` | lit les fichiers Python de `airflow/dags` |

dbt est installé dans l'image, dans un environnement Python **séparé**
(`/home/airflow/dbt-venv`) : les dépendances de dbt et d'Airflow
entreraient en conflit si on les mélangeait.

### DAG `smart_meter_transform` (toutes les 2 minutes)

```
verifier_fraicheur                      dbt source freshness : Spark écrit-il toujours ?
dbt_build_staging ──► dbt_build_marts   modèles + tests, dans l'ordre
```

- Si un test de staging échoue, les marts **ne sont pas** reconstruits : le
  tableau de bord garde la dernière version saine.
- Si Spark est arrêté, `verifier_fraicheur` échoue (run en rouge), mais les
  marts sont quand même mis à jour.
- `max_active_runs=1` : deux `dbt build` ne tournent jamais en même temps.

### DAG `smart_meter_daily_report` (chaque nuit à minuit UTC)

```
verifier_donnees ──► construire_rapport
```

Le DAG écrit le bilan par ville de la veille dans `reports/rapport_AAAA-MM-JJ.csv`
(séparateur `;`, s'ouvre dans Excel). S'il n'y a aucune donnée ce jour-là, le
rapport est **sauté**, pas en échec. Pour un run manuel, cliquer sur
**Trigger** et indiquer une date dans le champ `jour` (vide = aujourd'hui).

### Sur une base créée avant les phases 5 et 6

Les scripts de `sql/` ne s'exécutent qu'à la **création** de PostgreSQL.
Sur une base existante, les lancer une fois à la main :

```powershell
Get-Content sql\02_grafana_reader.sql | docker exec -i postgres psql -U pipeline -d energy
```

```powershell
Get-Content sql\03_airflow_db.sql | docker exec -i postgres psql -U pipeline -d energy
```
