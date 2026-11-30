import json
from confluent_kafka import Producer

# 1. Configuration : comment joindre Kafka et quelles garanties demander
producer = Producer({
    "bootstrap.servers": "localhost:9092",   # la porte PLAINTEXT_HOST (depuis le PC)
    "acks": "all",                           # attendre que Kafka confirme l'écriture
    "partitioner": "murmur2_random",         # même calcul de partition que les outils Java
})

# 2. Le callback : appelé quand Kafka confirme (ou refuse) un message
def on_delivery(err, msg):
    if err is not None:
        print(f"ECHEC : {err}")
    else:
        print(f"OK   clé={msg.key().decode()}   partition={msg.partition()}   offset={msg.offset()}")

# 3. Les messages à envoyer
readings = [
    {"meter_id": "MTR-0001", "voltage_v": 230.5},
    {"meter_id": "MTR-0002", "voltage_v": 228.1},
    {"meter_id": "MTR-0001", "voltage_v": 231.2},
]

for reading in readings:
    producer.produce(
        topic="meter-readings",
        key=reading["meter_id"],        # la clé : elle choisit la partition
        value=json.dumps(reading),      # dictionnaire Python -> texte JSON (sérialisation)
        callback=on_delivery,           # l'accusé de réception
    )

# 4. Attendre que tout soit parti et confirmé
producer.flush()
print("Terminé.")