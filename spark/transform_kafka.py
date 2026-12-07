"""
Étape 3.4 : transformer les messages et détecter les anomalies
JSON -> colonnes typées, validation, règles d'anomalie.
Affiche un bilan par micro-batch et quelques anomalies.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("transform-kafka-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Le schéma : la forme attendue d'un message JSON
SCHEMA = StructType([
    StructField("meter_id", StringType()),
    StructField("event_time", StringType()),
    StructField("consumption_kwh", DoubleType()),
    StructField("voltage_v", DoubleType()),
    StructField("current_a", DoubleType()),
    StructField("region", StringType()),
])

# 2. Lire Kafka (comme à l'étape 3.3)
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "meter-readings")
    .option("startingOffsets", "latest")
    .load()
)

# 3. Désérialiser : octets -> texte -> colonnes typées
parsed = (
    raw.select(
        F.col("value").cast("string").alias("raw_value"),            # le texte brut, pour voir les messages invalides
        F.from_json(F.col("value").cast("string"), SCHEMA).alias("data"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )
    .select("raw_value", "data.*", "kafka_partition", "kafka_offset")  # "data.*" = une colonne par champ JSON
    .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
)

# 4. Valider : un message sans compteur ou sans date est inutilisable
is_valid = F.col("meter_id").isNotNull() & F.col("event_time").isNotNull()

# 5. Détecter les anomalies (règles métier)
anomaly_type = (
    F.when(F.col("consumption_kwh") < 0, "NEGATIVE_CONSUMPTION")
    .when(F.col("consumption_kwh") > 3, "CONSUMPTION_SPIKE")
    .when((F.col("voltage_v") < 207) | (F.col("voltage_v") > 253), "VOLTAGE_OUT_OF_RANGE")
)   # aucune règle vraie -> NULL (pas d'anomalie)

enriched = (
    parsed
    .withColumn("is_valid", is_valid)
    .withColumn("anomaly_type", anomaly_type)
    .withColumn("is_anomaly", F.col("anomaly_type").isNotNull())
)


# 6. Pour chaque micro-batch : un bilan + quelques exemples
def show_batch(batch_df, batch_id):
    batch_df = batch_df.persist()          # garder le lot en mémoire : on va le lire plusieurs fois
    total = batch_df.count()
    if total == 0:
        batch_df.unpersist()
        return

    invalid = batch_df.filter(~F.col("is_valid"))
    valid = batch_df.filter(F.col("is_valid"))
    nb_invalid = invalid.count()

    counts = {
        row["anomaly_type"]: row["count"]
        for row in valid.filter("is_anomaly").groupBy("anomaly_type").count().collect()
    }

    print(
        f"\n=== Micro-batch {batch_id} : lus={total}  valides={total - nb_invalid}  "
        f"invalides={nb_invalid}  anomalies={sum(counts.values())}  {counts}",
        flush=True,
    )

    (valid.filter("is_anomaly")
        .select("meter_id", "event_time", "consumption_kwh", "voltage_v",
                "anomaly_type", "kafka_partition", "kafka_offset")
        .show(5, truncate=False))

    if nb_invalid > 0:
        print("Messages invalides :", flush=True)
        invalid.select("raw_value", "kafka_partition", "kafka_offset").show(5, truncate=False)

    batch_df.unpersist()


query = (
    enriched.writeStream
    .foreachBatch(show_batch)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()