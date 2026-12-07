"""
DAG smart_meter_daily_report (Phase 6)
--------------------------------------
Chaque nuit : le bilan de la journée précédente, par ville, enregistré
dans reports/rapport_AAAA-MM-JJ.csv (dossier partagé avec le PC).

    verifier_donnees ──► construire_rapport

- Run planifié (minuit UTC) : il traite la journée qui vient de se terminer.
- Run manuel (bouton "Trigger") : il traite la journée choisie dans le
  paramètre "jour", ou aujourd'hui si le champ est vide.
- S'il n'y a aucune mesure ce jour-là, le rapport est SAUTÉ (gris), pas en échec.
"""
import csv
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import DAG, Param, get_current_context, task

REPORTS_DIR = Path("/opt/airflow/reports")
CONN_ID = "energy_db"      # défini par la variable AIRFLOW_CONN_ENERGY_DB (docker-compose.yml)

REPORT_SQL = """
    SELECT
        region,
        count(DISTINCT meter_id)                                  AS compteurs_actifs,
        sum(nb_readings)                                          AS mesures,
        round(sum(total_kwh), 2)                                  AS consommation_kwh,
        round(sum(total_kwh) / count(DISTINCT meter_id), 2)       AS kwh_par_compteur,
        sum(nb_anomalies)                                         AS anomalies,
        round(100.0 * sum(nb_anomalies) / sum(nb_readings), 2)    AS taux_anomalies_pct,
        sum(nb_spikes)                                            AS pics,
        sum(nb_voltage_issues)                                    AS tensions_hors_norme,
        sum(nb_negative)                                          AS valeurs_negatives,
        sum(nb_late)                                              AS mesures_en_retard
    FROM marts.fct_meter_hourly
    WHERE event_hour >= %(debut)s AND event_hour < %(fin)s
    GROUP BY region
    ORDER BY region
"""


def report_day() -> date:
    """La journée à traiter, selon le type de run (voir la description du DAG)."""
    ctx = get_current_context()
    dag_run = ctx["dag_run"]
    if dag_run.run_type == "manual":
        jour = (ctx["params"].get("jour") or "").strip()
        return date.fromisoformat(jour) if jour else dag_run.run_after.date()
    # Run planifié de minuit : la journée qui VIENT DE SE TERMINER.
    # Attention : avec Airflow 3, "@daily" ne crée pas d'intervalle de données
    # (data_interval_start = data_interval_end = minuit du jour qui commence).
    # "La veille de data_interval_end" est juste dans tous les cas.
    return ctx["data_interval_end"].date() - timedelta(days=1)


with DAG(
    dag_id="smart_meter_daily_report",
    description="Bilan quotidien par ville (CSV)",
    schedule="@daily",                       # chaque nuit à minuit (UTC)
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={
        "jour": Param("", type="string",
                      description="Run manuel : journée AAAA-MM-JJ (vide = aujourd'hui)"),
    },
    tags=["smart-meter", "rapport"],
    doc_md=__doc__,
) as dag:

    @task
    def verifier_donnees() -> str:
        """Saute le rapport si aucune mesure n'existe pour la journée."""
        jour = report_day()
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        n = hook.get_first(
            "SELECT count(*) FROM marts.fct_meter_hourly "
            "WHERE event_hour >= %(debut)s AND event_hour < %(fin)s",
            parameters={"debut": jour, "fin": jour + timedelta(days=1)},
        )[0]
        print(f"Journée {jour} : {n} lignes (compteur x heure) dans fct_meter_hourly")
        if n == 0:
            raise AirflowSkipException(f"Aucune donnée pour le {jour}")
        return jour.isoformat()

    @task
    def construire_rapport(jour_iso: str) -> str:
        """Calcule le bilan par ville et l'écrit dans un fichier CSV."""
        jour = date.fromisoformat(jour_iso)
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(REPORT_SQL, {"debut": jour, "fin": jour + timedelta(days=1)})
            columns = [c[0] for c in cur.description]
            rows = cur.fetchall()

        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        path = REPORTS_DIR / f"rapport_{jour_iso}.csv"
        # utf-8-sig + ";" : le fichier s'ouvre proprement dans Excel en français
        with open(path, "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f, delimiter=";")
            writer.writerow(columns)
            writer.writerows(rows)

        total_kwh = sum(r[columns.index("consommation_kwh")] or 0 for r in rows)
        total_anomalies = sum(r[columns.index("anomalies")] or 0 for r in rows)
        print(f"Rapport du {jour_iso} : {len(rows)} villes, {total_kwh} kWh, "
              f"{total_anomalies} anomalies -> {path}")
        return str(path)

    construire_rapport(verifier_donnees())
