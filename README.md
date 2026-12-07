# Pipeline temps réel : compteurs intelligents

50 compteurs électriques simulés envoient une mesure par seconde. Les mesures
traversent un pipeline de données complet, jusqu'à un tableau de bord mis à
jour en direct.

```
 simulateur Python ──► Kafka ──► Spark Structured Streaming ──► PostgreSQL (raw)
  (Phase 2)          (Phase 1)    validation + anomalies          │
                                  écriture idempotente (Phase 3)  ▼
                                                        dbt : staging + marts (Phase 4)
                                                        relancé chaque minute (Phase 5)
                                                                  │
                                                                  ▼
                                                        Grafana (Phase 5)
```

| Service | Adresse | Rôle |
|---|---|---|
| Kafka | `localhost:9092` | reçoit les mesures (topic `meter-readings`, 3 partitions) |
| Kafka UI | http://localhost:8085 | voir les messages dans Kafka |
| PostgreSQL | `localhost:5432` (pipeline / pipeline) | base `energy` : schémas `raw`, `staging`, `marts` |
| Spark | conteneur `spark` | Kafka → PostgreSQL en continu |
| dbt | conteneur `dbt` | `dbt build` toutes les 60 s |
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
| `sql/` | création des tables brutes et de l'utilisateur en lecture seule de Grafana |
| `dbt/` | modèles et tests dbt, voir [dbt/README.md](dbt/README.md) |
| `grafana/` | source de données et tableau de bord, créés automatiquement au démarrage |
| `scripts/` | tests de résilience : panne de Spark, rejeu complet du topic |

## Phase 5 : tableau de bord

- **Mise à jour automatique des tables.** Le conteneur `dbt` lance `dbt build`
  toutes les 60 secondes (`DBT_INTERVAL_S`). Le modèle incrémental ne
  recalcule que les heures modifiées, donc chaque exécution prend quelques secondes.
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
  lisent les tables `marts`, avec jusqu'à 1 minute de décalage.

Sur une base PostgreSQL créée **avant** la phase 5, il faut créer une fois
l'utilisateur de Grafana à la main :

```powershell
Get-Content sql\02_grafana_reader.sql | docker exec -i postgres psql -U pipeline -d energy
```
