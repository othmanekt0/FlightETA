"""Simule le planning de l'aéroport : chaque avion en approche reçoit une porte et un agent."""
import json, os, random
import mysql.connector
from confluent_kafka import Consumer

PORTES = ["E22", "E24", "F31", "F33", "G12", "K41"]
base = mysql.connector.connect(host="mysql", user="debezium", password=os.environ["MYSQL_PASSWORD"],
                               database="aeroport", autocommit=True)
sql = base.cursor()
sql.execute("SELECT vol FROM affectations")
prevus = {vol for (vol,) in sql.fetchall()}

kafka = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "planning"})
kafka.subscribe(["avions.positions"])
while True:
    message = kafka.poll(1)
    if message is None or message.error():
        continue
    a = json.loads(message.value())["avion"]
    vol, altitude = a["flight"].strip(), a.get("alt_baro")
    if vol in prevus or altitude in (None, "ground") or altitude > 13000 or a.get("baro_rate", 0) >= 0:
        continue  # déjà prévu, ou pas en approche
    prevus.add(vol)
    sql.execute("INSERT INTO affectations (vol, porte, agent_id, statut) VALUES (%s, %s, %s, 'PREVUE')",
                (vol, random.choice(PORTES), random.randint(1, 3)))
    if random.random() < 0.1:  # parfois, la porte change
        sql.execute("UPDATE affectations SET porte = %s WHERE vol = %s", (random.choice(PORTES), vol))
    print("Affectation créée pour", vol, flush=True)
