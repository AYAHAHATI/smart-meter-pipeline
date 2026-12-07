"""
Étape 3.3 : premier programme Spark Structured Streaming
Lit le topic Kafka "meter-readings" en continu et affiche les messages à l'écran.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Démarrer Spark (le "driver")
spark = SparkSession.builder.appName("read-kafka-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")   # moins de messages techniques à l'écran

# 2. Brancher Spark sur Kafka (lecture en continu)
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")   # porte interne (entre conteneurs)
    .option("subscribe", "meter-readings")              # le topic à lire
    .option("startingOffsets", "latest")                # seulement les NOUVEAUX messages
    .load()
)

# 3. Rendre les messages lisibles : octets -> texte
messages = raw.select(
    F.col("partition"),
    F.col("offset"),
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
    F.col("timestamp"),
)

# 4. Afficher chaque micro-batch dans la console, toutes les 10 secondes
query = (
    messages.writeStream
    .format("console")
    .option("truncate", "false")      # afficher le JSON en entier
    .option("numRows", 5)             # 5 lignes par micro-batch
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()   # tourner sans fin ("runs forever")