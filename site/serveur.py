"""Small server for the 3D site: serves the page and reads the predictions from the serving database."""
import json, os
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
import mysql.connector

POSITIONS = """SELECT hex, vol, type, unix_timestamp(position_a) AS t, lat, lon, altitude_m, vitesse_kmh, distance_km,
    unix_timestamp(atterrissage_prevu) AS prevu, porte, agent_id, role, unix_timestamp(publie_a) AS publie
    FROM positions WHERE publie_a > from_unixtime(%s) AND position_a > from_unixtime(%s) AND position_a <= from_unixtime(%s)
    ORDER BY position_a"""
SESSIONS = """SELECT unix_timestamp(min(position_a)) AS debut, unix_timestamp(max(position_a)) AS fin FROM (
    SELECT position_a, sum(nouvelle) OVER (ORDER BY position_a) AS session FROM (
        SELECT position_a, coalesce(position_a > lag(position_a) OVER (ORDER BY position_a) + INTERVAL 5 MINUTE, 1) AS nouvelle
        FROM (SELECT DISTINCT position_a FROM positions) p) q) r
    GROUP BY session HAVING fin - debut > 120 ORDER BY debut DESC"""
# For each landed flight: what was predicted about 8 minutes before, and what happened
BILAN = """SELECT vol, unix_timestamp(position_a) + reel * 60 AS atterri, predit, reel FROM (
    SELECT *, row_number() OVER (PARTITION BY vol, date(position_a) ORDER BY abs(reel - 8)) AS rang FROM evaluation) e
    WHERE rang = 1 ORDER BY atterri DESC LIMIT 200"""


def lire(requete, *valeurs):
    with mysql.connector.connect(host="mysql", user="lecteur", password=os.environ["MYSQL_LECTURE"], database="gold") as base:
        curseur = base.cursor(dictionary=True)
        curseur.execute(requete, valeurs)
        return curseur.fetchall()


class Site(SimpleHTTPRequestHandler):
    def do_GET(self):
        url = urlparse(self.path)
        nombre = lambda nom: float(parse_qs(url.query).get(nom, ["0"])[0])
        try:
            if url.path == "/api/positions":
                donnees = lire(POSITIONS, nombre("publie"), nombre("debut"), nombre("fin"))
            elif url.path == "/api/sessions":
                donnees = lire(SESSIONS)
            elif url.path == "/api/catalogue":
                donnees = lire("SELECT * FROM catalogue")
            elif url.path == "/api/bilan":
                donnees = lire(BILAN)
            else:
                return super().do_GET()
            code = 200
        except (ValueError, mysql.connector.Error) as erreur:
            print("Error:", erreur)
            code, donnees = 503, {"erreur": "Data unavailable"}
        corps = json.dumps(donnees, default=float).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(corps)))
        self.end_headers()
        self.wfile.write(corps)

    def log_message(self, *_):
        pass


ThreadingHTTPServer(("", 8000), Site).serve_forever()
