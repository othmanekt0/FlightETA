import json, time
from datetime import datetime, timezone
import requests
from confluent_kafka import Producer

URL = "https://api.adsb.lol/v2/point/49.0097/2.5479/100"  # 185 km autour de CDG
AVIONS_DE_LIGNE = ("A19", "A2", "A3", "B37M", "B38M", "B39M", "B7", "BCS", "E1", "E2", "E7", "AT", "CRJ", "DH8")


def vol_de_ligne(a):  # RGPD : on ne garde ni les avions privés ni les militaires
    vol = a.get("flight", "")
    return (vol[:3].isalpha() and vol[3:4].isdigit()        # ex. AFR1234
            and a.get("t", "").startswith(AVIONS_DE_LIGNE)  # ex. A320
            and not a.get("dbFlags"))                       # militaire ou protégé


if __name__ == "__main__":
    kafka = Producer({"bootstrap.servers": "kafka:9092"})
    restantes = 500
    while restantes > 20:  # adsb.lol autorise 500 appels par jour
        reponse = requests.get(URL, timeout=15)
        reponse.raise_for_status()
        restantes = int(reponse.headers["x-ratelimit-remaining"])
        avions = [a for a in reponse.json()["ac"] if vol_de_ligne(a)]
        for a in avions:
            message = {"source": "adsb.lol", "recu_a": datetime.now(timezone.utc).isoformat(), "avion": a}
            kafka.produce("avions.positions", key=a["hex"], value=json.dumps(message))
        kafka.flush()
        print(len(avions), "avions envoyés, appels restants :", restantes, flush=True)
        time.sleep(10)
