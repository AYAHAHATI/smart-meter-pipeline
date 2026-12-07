# =============================================================
#  Image Spark du projet (Phase 3)
#  Point de départ : l'image officielle Apache Spark 3.5.3 (Python 3)
# =============================================================
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

# On passe en administrateur (root) uniquement pour installer
USER root

# psycopg2 : la bibliothèque Python pour parler à PostgreSQL
# (sert à l'INSERT ... ON CONFLICT DO NOTHING)
# /opt/ivy         : cache des connecteurs Java
# /opt/checkpoints : le checkpoint de Spark (sa progression dans Kafka)
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 \
 && mkdir -p /opt/ivy /opt/checkpoints \
 && chown -R spark:spark /opt/ivy /opt/checkpoints

# On revient à l'utilisateur normal "spark" : moins de droits = plus sûr
USER spark

# Dossier de travail : c'est là que sera monté notre code
WORKDIR /opt/app