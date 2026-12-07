# =============================================================
#  Image dbt du projet (Phase 5)
#  Exécute "dbt build" en boucle pour garder les tables marts à jour
#  (la boucle est définie dans docker-compose.yml)
# =============================================================
FROM python:3.11-slim

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Le projet dbt sera monté ici (voir docker-compose.yml)
WORKDIR /dbt
