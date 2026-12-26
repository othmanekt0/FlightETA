"""Lit les avions en direct autour de Paris-CDG (adsb.lol) et les envoie dans Kafka."""
import json
import os
import re
import signal
import threading
import urllib.error
import urllib.request
from datetime import datetime, timezone

URL = "https://api.adsb.lol/v2/point/49.0097/2.5479/100"  # CDG, rayon de 100 milles nautiques (185 km)
TOPIC = "avions.positions"
INTERVALLE = int(os.getenv("INTERVALLE_S", "10"))
RESERVE = 20  # requêtes gardées de côté sur les 500 autorisées par jour

# Indicatif de compagnie : 3 lettres puis un chiffre (AFR1234)
VOL_DE_LIGNE = re.compile(r"[A-Z]{3}\d")
# Types d'avions de ligne : Airbus, Boeing, Embraer, ATR, CRJ, Dash 8
AVION_DE_LIGNE = re.compile(
    r"A(30B|306|310|318|319|32[01]|33\d|34\d|359|35K|388|19N|20N|21N)|BCS[13]"
    r"|B(7\d\w|3[789]M|3XM)|E(1[3479]\w|75\w|29\w)|AT[47]\w|CRJ\w|DH8\w")


def est_vol_de_ligne(avion):
    """RGPD : on écarte avions privés, militaires et protégés avant tout stockage."""
    return bool(
        VOL_DE_LIGNE.match(avion.get("flight") or "")
        and AVION_DE_LIGNE.fullmatch(avion.get("t") or "")
        and not avion.get("dbFlags"))


def lire_avions():
    requete = urllib.request.Request(URL, headers={"User-Agent": "python-adsb-client/1.0"})
    with urllib.request.urlopen(requete, timeout=15) as reponse:
        restantes = int(reponse.headers.get("x-ratelimit-remaining", RESERVE + 1))
        return json.load(reponse), restantes


def main():
    from confluent_kafka import Producer

    producteur = Producer({
        "bootstrap.servers": os.getenv("KAFKA", "127.0.0.1:9094"),
        "enable.idempotence": True,  # pas de doublon si un envoi est retenté
        "compression.type": "gzip",
    })
    echecs = []
    arret = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: arret.set())
    signal.signal(signal.SIGINT, lambda *_: arret.set())

    while not arret.is_set():
        try:
            donnees, restantes = lire_avions()
        except urllib.error.HTTPError as erreur:
            if erreur.code == 429:
                print("Quota adsb.lol atteint, réessayer dans",
                      erreur.headers.get("Retry-After"), "s. Arrêt.", flush=True)
                break
            print("Erreur adsb.lol :", erreur, flush=True)
            arret.wait(30)
            continue
        except (OSError, ValueError) as erreur:  # réseau coupé ou réponse illisible
            print("Erreur adsb.lol :", erreur, flush=True)
            arret.wait(30)
            continue

        recu_a = datetime.now(timezone.utc).isoformat()
        gardes = [a for a in donnees["ac"] if est_vol_de_ligne(a)]
        for avion in gardes:
            message = {"source": "adsb.lol", "recu_a": recu_a,
                       "api_ms": donnees["now"], "avion": avion}
            # clé = identifiant de l'avion : ses positions restent dans la même partition, dans l'ordre
            producteur.produce(TOPIC, key=avion["hex"], value=json.dumps(message),
                               on_delivery=lambda err, _: err and echecs.append(err))
        producteur.flush(15)
        print(f"{recu_a[11:19]} UTC | {len(gardes)} avions envoyés, "
              f"{len(donnees['ac']) - len(gardes)} écartés | échecs Kafka : {len(echecs)} "
              f"| requêtes restantes : {restantes}", flush=True)
        echecs.clear()

        if restantes <= RESERVE:
            print("Réserve de requêtes atteinte. Arrêt.", flush=True)
            break
        arret.wait(INTERVALLE)
    producteur.flush(15)


if __name__ == "__main__":
    main()
