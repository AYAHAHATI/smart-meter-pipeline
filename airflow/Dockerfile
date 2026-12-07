# =============================================================
#  Image Airflow du projet (Phase 6)
#  Point de départ : l'image officielle Apache Airflow 3.2.2
#  + dbt, installé dans un environnement Python SÉPARÉ :
#    dbt et Airflow ont chacun leurs dépendances, qui peuvent
#    entrer en conflit si on les mélange.
# =============================================================
FROM apache/airflow:3.2.2

# requirements.txt vient du dossier dbt/ (voir additional_contexts dans docker-compose.yml)
COPY --from=dbt requirements.txt /tmp/dbt-requirements.txt

RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt

# La commande dbt est disponible ici pour les tâches des DAGs
ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt
