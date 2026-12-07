"""
Simulateur de compteurs intelligents (Phase 2)
----------------------------------------------
50 compteurs envoient chacun une mesure par seconde dans le topic Kafka
"meter-readings". Environ 3 % des mesures sont des anomalies volontaires
et 2 % arrivent "en retard" (event_time dans le passé).

Temps accéléré : une mesure représente la consommation d'un intervalle de
15 minutes (comme un vrai compteur), mais on l'envoie chaque seconde pour
produire assez de volume et tester le streaming.

Lancer :   python producer\\meter_producer.py
           python producer\\meter_producer.py --duration 90   (s'arrête seul après 90 s)
Arrêter :  Ctrl + C
"""
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

# ------------------------------------------------------------------ paramètres
TOPIC = "meter-readings"
NB_METERS = 50
SEND_EVERY_S = 1.0            # chaque compteur envoie une mesure par seconde
READING_INTERVAL_MIN = 15     # durée représentée par une mesure (temps accéléré)
REGIONS = ["Rabat", "Casablanca", "Fes", "Marrakech", "Tanger"]

P_SPIKE = 0.01                # 1 % : pic de consommation
P_VOLTAGE = 0.01              # 1 % : tension hors norme
P_NEGATIVE = 0.01             # 1 % : valeur impossible (compteur défectueux)
P_LATE = 0.02                 # 2 % : message en retard

# ------------------------------------------------------------------ producteur Kafka
producer = Producer({
    "bootstrap.servers": "localhost:9092",   # porte PLAINTEXT_HOST (depuis le PC)
    "acks": "all",                           # confirmation par toutes les copies à jour
    "enable.idempotence": True,              # pas de doublon si un envoi est retenté
    "partitioner": "murmur2_random",         # même calcul de partition que les clients Java
    "linger.ms": 50,                         # attend 50 ms pour regrouper les messages en lots
})

stats = {"sent": 0, "ok": 0, "errors": 0, "anomalies": 0, "late": 0}


def create_meters(n):
    """Crée n compteurs fixes : identifiant, ville et puissance moyenne du foyer."""
    rng = random.Random(42)   # graine fixe : les mêmes compteurs à chaque lancement
    return [
        {
            "meter_id": f"MTR-{i:04d}",
            "region": rng.choice(REGIONS),
            "base_kw": round(rng.uniform(0.3, 1.5), 2),   # puissance moyenne du foyer (kW)
        }
        for i in range(1, n + 1)
    ]


def make_reading(meter):
    """Construit une mesure physiquement cohérente, parfois anormale ou en retard."""
    voltage = random.gauss(230, 2.5)                          # tension autour de 230 V
    power_kw = meter["base_kw"] * random.uniform(0.5, 1.6)    # la consommation varie
    consumption = power_kw * READING_INTERVAL_MIN / 60        # énergie = puissance x durée

    # --- anomalies volontaires (au plus une par mesure)
    r = random.random()
    if r < P_SPIKE:
        consumption = random.uniform(3.5, 6.0)                # pic : plus de 3 kWh en 15 min
    elif r < P_SPIKE + P_VOLTAGE:
        voltage = random.choice([random.uniform(180, 200), random.uniform(258, 270)])
    elif r < P_SPIKE + P_VOLTAGE + P_NEGATIVE:
        consumption = -consumption                            # valeur impossible
    is_anomaly = r < P_SPIKE + P_VOLTAGE + P_NEGATIVE

    # --- intensité cohérente avec la puissance : I = P / U
    current = abs(consumption) * (60 / READING_INTERVAL_MIN) * 1000 / voltage

    # --- heure de la mesure (UTC), parfois dans le passé = message en retard
    event_time = datetime.now(timezone.utc)
    is_late = random.random() < P_LATE
    if is_late:
        event_time -= timedelta(minutes=random.randint(2, 15))

    reading = {
        "meter_id": meter["meter_id"],
        "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S"),
        "consumption_kwh": round(consumption, 4),
        "voltage_v": round(voltage, 2),
        "current_a": round(current, 2),
        "region": meter["region"],
    }
    return reading, is_anomaly, is_late


def on_delivery(err, msg):
    """Accusé de réception : appelé quand Kafka confirme (ou refuse) un message."""
    if err is not None:
        stats["errors"] += 1
        print(f"ECHEC d'envoi : {err}")
    else:
        stats["ok"] += 1


def send(reading):
    """Envoie une mesure ; si le tampon est plein, laisse partir des messages puis réessaie."""
    while True:
        try:
            producer.produce(
                TOPIC,
                key=reading["meter_id"],
                value=json.dumps(reading),
                callback=on_delivery,
            )
            return
        except BufferError:
            producer.poll(0.5)


def print_stats():
    print(
        f"[{datetime.now():%H:%M:%S}] envoyés={stats['sent']}  confirmés={stats['ok']}  "
        f"erreurs={stats['errors']}  anomalies={stats['anomalies']}  en_retard={stats['late']}"
    )


def main():
    parser = argparse.ArgumentParser(description="Simulateur de compteurs intelligents")
    parser.add_argument("--duration", type=int, default=0,
                        help="durée d'envoi en secondes (0 = sans fin, arrêt avec Ctrl + C)")
    args = parser.parse_args()

    meters = create_meters(NB_METERS)
    print(f"{NB_METERS} compteurs -> topic '{TOPIC}'. Ctrl + C pour arrêter.", flush=True)
    start = time.monotonic()
    last_report = start

    try:
        while True:
            cycle_start = time.monotonic()
            if args.duration and cycle_start - start >= args.duration:
                print(f"Durée de {args.duration} s atteinte, arrêt.", flush=True)
                break

            for meter in meters:
                reading, is_anomaly, is_late = make_reading(meter)
                send(reading)
                stats["sent"] += 1
                stats["anomalies"] += is_anomaly
                stats["late"] += is_late

            producer.poll(0)                      # traite les accusés de réception reçus

            if time.monotonic() - last_report >= 10:
                print_stats()
                last_report = time.monotonic()

            # attendre la fin de la seconde pour garder un rythme régulier
            time.sleep(max(0.0, SEND_EVERY_S - (time.monotonic() - cycle_start)))

    except KeyboardInterrupt:
        print("\nArrêt demandé, envoi des derniers messages...")
    finally:
        remaining = producer.flush(10)            # attendre les messages encore dans le tampon
        print_stats()
        print(f"Messages non envoyés : {remaining}", flush=True)


if __name__ == "__main__":
    main()