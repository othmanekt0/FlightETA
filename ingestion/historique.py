"""Lit une journée d'historique adsb.lol sans la stocker, et garde les avions de ligne autour de CDG.
Usage : python historique.py 2026.12.27"""
import csv, gzip, json, os, sys, tarfile, time
from datetime import datetime, timezone
from math import asin, cos, radians, sin, sqrt
import requests
from urllib3.exceptions import HTTPError
from avions import AVIONS_DE_LIGNE, vol_de_ligne

jour = sys.argv[1]
nom = f"v{jour}-planes-readsb-prod-0"
URL = f"https://github.com/adsblol/globe_history_{jour[:4]}/releases/download/{nom}/{nom}.tar"


class Archive:
    """Les deux morceaux .aa et .ab, lus comme un seul fichier. Si la connexion coupe, on reprend au même endroit."""
    def __init__(self):
        self.morceaux, self.position = [".aa", ".ab"], 0
        self.ouvrir()

    def ouvrir(self):
        self.flux = requests.get(URL + self.morceaux[0], stream=True, timeout=60,
                                 headers={"Range": f"bytes={self.position}-"})
        self.flux.raise_for_status()

    def read(self, n):
        for essai in range(20):
            try:
                bloc = self.flux.raw.read(n)
                self.position += len(bloc)
                if bloc or len(self.morceaux) == 1:
                    return bloc
                self.morceaux.pop(0)  # premier morceau fini, on passe au second
                self.position = 0
                self.ouvrir()
            except (requests.RequestException, HTTPError, OSError) as e:
                print(jour, "coupure, reprise à", self.position, type(e).__name__, flush=True)
                time.sleep(5 * (essai + 1))
                try:
                    self.ouvrir()
                except requests.RequestException:
                    pass
        raise RuntimeError("Connexion perdue")


def distance_cdg(lat, lon):
    a, b = radians(49.0097), radians(lat)
    return 12742 * asin(sqrt(sin((b - a) / 2) ** 2 + cos(a) * cos(b) * sin(radians(lon - 2.5479) / 2) ** 2))


def positions(avion):
    vol = ""
    for p in avion["trace"]:  # p = [secondes, lat, lon, altitude, vitesse, cap, _, montée, détails, ...]
        vol = (p[8] or {}).get("flight", vol)
        if abs(p[1] - 49) > 1.7 or abs(p[2] - 2.5) > 2.6 or None in (p[3], p[4]):
            continue
        distance = distance_cdg(p[1], p[2])
        if distance < 185 and vol_de_ligne({"flight": vol, "t": avion["t"], "dbFlags": avion.get("dbFlags")}):
            sol = p[3] == "ground"
            yield (avion["icao"], vol.strip(), avion["t"],
                   datetime.fromtimestamp(avion["timestamp"] + p[0], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   p[1], p[2], sol, 0 if sol else p[3] * 0.3048, p[4] * 1.852,
                   "" if p[7] is None else p[7] * 0.3048, p[5], distance)


if __name__ == "__main__":
    os.makedirs("/lake/historique", exist_ok=True)
    fichier = f"/lake/historique/{jour}.csv.gz"
    lus = gardes = 0
    with tarfile.open(fileobj=Archive(), bufsize=1 << 20, mode="r|") as archive, \
            gzip.open(fichier + ".tmp", "wt", newline="") as sortie:
        ecrire = csv.writer(sortie).writerows
        for f in archive:
            if "trace_full_" not in f.name:
                continue
            avion = json.loads(gzip.decompress(archive.extractfile(f).read()))
            lus += 1
            if avion.get("t", "").startswith(AVIONS_DE_LIGNE):
                lignes = list(positions(avion))
                gardes += bool(lignes)
                ecrire(lignes)
            if lus % 5000 == 0:
                print(jour, lus, "avions lus,", gardes, "gardés", flush=True)
    os.rename(fichier + ".tmp", fichier)
    print(jour, "terminé :", lus, "avions lus,", gardes, "gardés")
