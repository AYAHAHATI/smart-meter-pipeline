"""
Étape 3.5 : le traitement temps réel complet
Kafka -> Spark (validation + détection d'anomalies) -> PostgreSQL (raw.meter_readings)
Écriture idempotente : un message Kafka n'est jamais enregistré deux fois.
"""
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# ------------------------------------------------------------------ configuration
KAFKA_SERVERS = "kafka:29092"                       # porte interne de Kafka
TOPIC = "meter-readings"
CHECKPOINT = "/opt/checkpoints/meter_readings"      # la progression de Spark (volume Docker)

JDBC_URL = "jdbc:postgresql://postgres:5432/energy"
DB = {"host": "postgres", "port": 5432, "dbname": "energy",
      "user": "pipeline", "password": "pipeline"}

COLUMNS = ["meter_id", "event_time", "consumption_kwh", "voltage_v", "current_a",
           "region", "is_anomaly", "anomaly_type", "kafka_partition", "kafka_offset"]

# Copie de la table tampon vers la table finale, en ignorant les messages déjà présents
INSERT_SQL = f"""
    INSERT INTO raw.meter_readings ({", ".join(COLUMNS)})
    SELECT {", ".join(COLUMNS)} FROM raw.meter_readings_batch
    ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""

SCHEMA = StructType([
    StructField("meter_id", StringType()),
    StructField("event_time", StringType()),
    StructField("consumption_kwh", DoubleType()),
    StructField("voltage_v", DoubleType()),
    StructField("current_a", DoubleType()),
    StructField("region", StringType()),
])

spark = SparkSession.builder.appName("smart-meter-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ------------------------------------------------------------------ 1. lire Kafka
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")      # 1er démarrage : depuis le début du topic
    .option("maxOffsetsPerTrigger", 5000)       # au plus 5 000 messages par micro-batch
    .option("failOnDataLoss", "false")          # ne pas planter si Kafka a déjà effacé des messages
    .load()
)

# ------------------------------------------------------------------ 2. transformer
parsed = (
    raw.select(
        F.from_json(F.col("value").cast("string"), SCHEMA).alias("data"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )
    .select("data.*", "kafka_partition", "kafka_offset")
    .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
)

anomaly_type = (
    F.when(F.col("consumption_kwh") < 0, "NEGATIVE_CONSUMPTION")
    .when(F.col("consumption_kwh") > 3, "CONSUMPTION_SPIKE")
    .when((F.col("voltage_v") < 207) | (F.col("voltage_v") > 253), "VOLTAGE_OUT_OF_RANGE")
)

enriched = (
    parsed
    .withColumn("is_valid", F.col("meter_id").isNotNull() & F.col("event_time").isNotNull())
    .withColumn("anomaly_type", anomaly_type)
    .withColumn("is_anomaly", F.col("anomaly_type").isNotNull())
)


# ------------------------------------------------------------------ 3. écrire chaque micro-batch
def write_batch(batch_df, batch_id):
    batch_df = batch_df.persist()                   # le lot est lu plusieurs fois
    total = batch_df.count()
    if total == 0:
        batch_df.unpersist()
        return

    valid = batch_df.filter("is_valid").select(*COLUMNS)
    nb_valid = valid.count()
    nb_anomalies = valid.filter("is_anomaly").count()

    # a) Spark écrit le lot dans une table tampon (vidée puis remplie à chaque lot)
    (valid.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "raw.meter_readings_batch")
        .option("user", DB["user"])
        .option("password", DB["password"])
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true")
        .mode("overwrite")
        .save())

    # b) PostgreSQL copie la table tampon dans la table finale, sans doublons
    conn = psycopg2.connect(**DB)
    try:
        with conn:                                  # transaction : tout ou rien
            with conn.cursor() as cur:
                cur.execute(INSERT_SQL)
                inserted = cur.rowcount
    finally:
        conn.close()

    print(
        f"[batch {batch_id}] lus={total}  valides={nb_valid}  invalides={total - nb_valid}  "
        f"inseres={inserted}  deja_presents={nb_valid - inserted}  anomalies={nb_anomalies}",
        flush=True,
    )
    batch_df.unpersist()


# ------------------------------------------------------------------ 4. démarrer le flux
query = (
    enriched.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()