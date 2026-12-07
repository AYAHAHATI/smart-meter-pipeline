"""
DAG smart_meter_transform (Phase 6)
-----------------------------------
Toutes les 2 minutes : reconstruit les tables dbt et vérifie que Spark
écrit toujours. Remplace la boucle "dbt build" du conteneur dbt (Phase 5).

    verifier_fraicheur                       (indépendante : surveille Spark)

    dbt_build_staging ──► dbt_build_marts    (modèles + tests, dans l'ordre)

- Si les tests de staging échouent, les marts ne sont PAS reconstruits :
  le tableau de bord garde la dernière version saine au lieu d'afficher
  des données douteuses.
- Si Spark n'écrit plus, verifier_fraicheur échoue : le run apparaît en
  rouge dans Airflow, mais les marts sont quand même mis à jour.
"""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

DBT = os.environ.get("DBT_BIN", "dbt")
DBT_DIR = "/opt/airflow/dbt/smart_meter"     # le projet dbt, monté par docker-compose


def dbt_task(task_id: str, dbt_args: str, **kwargs) -> BashOperator:
    """Une tâche Airflow qui lance une commande dbt."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{DBT} {dbt_args} --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
        # Chaque tâche a ses propres fichiers de travail : deux commandes dbt
        # qui tournent en même temps ne doivent pas écrire au même endroit.
        env={
            "DBT_TARGET_PATH": f"/tmp/dbt/{task_id}/target",
            "DBT_LOG_PATH": f"/tmp/dbt/{task_id}/logs",
        },
        append_env=True,     # garder aussi les variables du conteneur (PG_HOST...)
        **kwargs,
    )


with DAG(
    dag_id="smart_meter_transform",
    description="dbt build (staging puis marts) + fraîcheur de la source",
    schedule="*/2 * * * *",                 # toutes les 2 minutes
    start_date=datetime(2026, 12, 1),
    catchup=False,                          # ne pas rattraper les runs passés
    max_active_runs=1,                      # jamais deux dbt build en même temps
    dagrun_timeout=timedelta(minutes=10),
    default_args={"retries": 1, "retry_delay": timedelta(seconds=20)},
    tags=["smart-meter", "dbt"],
    doc_md=__doc__,
) as dag:

    verifier_fraicheur = dbt_task(
        "verifier_fraicheur",
        "source freshness",
        retries=0,            # inutile de réessayer : la réponse ne changera pas en 20 s
    )

    dbt_build_staging = dbt_task("dbt_build_staging", "build --select path:models/staging")
    dbt_build_marts = dbt_task("dbt_build_marts", "build --select path:models/marts")

    dbt_build_staging >> dbt_build_marts
