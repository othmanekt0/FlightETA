"""Test de bout en bout : python tests/e2e.py (toute la plateforme doit être lancée).
Suit de vrais avions et un faux agent, de la source jusqu'aux dashboards, puis efface l'agent (RGPD)."""
import json, subprocess, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path

RACINE = Path(__file__).parent.parent
ENV = dict(l.split("=", 1) for l in (RACINE / ".env").read_text().splitlines() if "=" in l and not l.startswith("#"))
resultats = []


def docker(*commande, entree=None):
    r = subprocess.run(["docker", "compose", *commande], cwd=RACINE, input=entree, capture_output=True, text=True, encoding="utf8")
    return r.stdout + (r.stderr if r.returncode else "")


def sql(requete, compte="debezium", base="aeroport"):
    variable = "MYSQL_LECTURE" if compte == "lecteur" else "MYSQL_PASSWORD"
    return docker("exec", "-T", "mysql", "sh", "-c", f'MYSQL_PWD=${variable} mysql -N -u{compte} {base}', entree=requete).strip()


def spark(code):
    """Exécute un petit programme Spark et renvoie son résultat JSON."""
    code = 'import json\nfrom pyspark.sql import SparkSession\nspark = SparkSession.builder.getOrCreate()\n' \
           't = lambda nom: spark.read.format("delta").load("/lake/" + nom)\nprint("\\nJSON" + json.dumps(' + code + '))\n'
    sortie = docker("exec", "-T", "spark", "sh", "-c", "cat > /tmp/v.py && /opt/spark/bin/spark-submit /tmp/v.py", entree=code)
    return json.loads(sortie.split("\nJSON")[1].splitlines()[0])


def web(adresse, donnees=None, **entetes):
    requete = urllib.request.Request(adresse, donnees and json.dumps(donnees).encode(), {"Content-Type": "application/json", **entetes})
    with urllib.request.urlopen(requete, timeout=60) as r:
        corps = r.read().decode("utf8", "replace")
        return json.loads(corps) if "json" in r.headers.get("Content-Type", "") else corps


def verifier(nom, condition, detail=""):
    resultats.append(bool(condition))
    print("OK    " if condition else "ERREUR", nom, f"({detail})" if detail != "" else "", flush=True)


def attendre(test, secondes):
    fin = time.time() + secondes
    while time.time() < fin:
        if valeur := test():
            return valeur
        time.sleep(5)


print("1. Les pages web répondent")
for nom, port, chemin in (("Kafka UI", 8090, ""), ("MLflow", 8091, "health"), ("Airflow", 8092, "api/v2/monitor/health"),
                          ("Superset", 8093, "health"), ("Grafana", 8094, "api/health"), ("Site 3D", 8095, "")):
    verifier(nom, web(f"http://localhost:{port}/{chemin}"))

print("2. De vrais avions, du ciel jusqu'à la prédiction")
debut = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
docker("--profile", "direct", "up", "-d", "avions", "planning")
nouvelles = lambda: int(sql(f"SELECT count(*) FROM positions WHERE position_a > '{debut}' AND minutes IS NOT NULL", "lecteur", "gold"))
verifier("Prédictions pour des avions captés après le début du test", attendre(nouvelles, 240), nouvelles())

print("3. Le planning : un agent, une affectation correcte et une fausse")
agent = sql("INSERT INTO agents (nom, email, telephone, role) VALUES ('Nom Secret E2E', 'secret-e2e@example.com', '0699999999', 'TEST'); SELECT last_insert_id()")
sql(f"INSERT INTO affectations (vol, porte, agent_id, statut) VALUES ('E2E001', 'A01', {agent}, 'PREVUE'), ('E2E002', 'A02', {agent}, 'STATUT_FAUX');"
    "UPDATE affectations SET porte = 'B99' WHERE vol = 'E2E001'")
time.sleep(75)
r = spark(f'''{{
    "silver": [l.porte for l in t("silver/affectations").where("vol LIKE 'E2E%'").collect()],
    "agent": t("silver/agents").where("agent_id = {agent}").count(),
    "quarantaine": [l.regle for l in t("quarantaine").where("valeur LIKE '%E2E002%'").collect()],
    "nom": t("bronze").where("valeur LIKE '%Secret%' OR valeur LIKE '%secret-e2e%' OR valeur LIKE '%0699999999%'").count(),
    "doublons": t("silver/positions").groupBy("hex", "position_a").count().where("count > 1").count(),
    "doublons_bronze": t("bronze").groupBy("topic", "partition", "offset").count().where("count > 1").count()}}''')
docker("stop", "avions", "planning")  # assez de données : on économise le quota de l'API
verifier("Silver garde seulement la dernière porte", r["silver"] == ["B99"], r["silver"])
verifier("L'agent est dans Silver", r["agent"] == 1)
verifier("Le statut faux est en quarantaine", r["quarantaine"] == ["statut : expect_column_values_to_be_in_set"], r["quarantaine"])
verifier("Nom, email et téléphone jamais sortis de MySQL", r["nom"] == 0)
verifier("Aucun doublon dans Bronze ni Silver", r["doublons"] == r["doublons_bronze"] == 0)

print("4. Effacement RGPD de l'agent")
sql(f"DELETE FROM affectations WHERE agent_id = {agent}; DELETE FROM agents WHERE agent_id = {agent}")
time.sleep(60)
sortie = docker("exec", "-T", "spark", "/opt/spark/bin/spark-submit", "/app/rgpd.py", agent)
verifier("Programme d'effacement", "effacé" in sortie)
r = spark(f'''[t("silver/agents").where("agent_id = {agent}").count(), t("silver/affectations").where("vol LIKE 'E2E%'").count(),
    t("bronze").where("topic LIKE 'cdc.%' AND valeur LIKE '%E2E00%'").count(), t("quarantaine").where("valeur LIKE '%E2E00%'").count()]''')
verifier("Plus aucune trace dans Silver, Bronze et la quarantaine", r == [0, 0, 0, 0], r)

print("5. Airflow lance Gold, les contrôles et le RGPD")
nom = f"e2e_{int(time.time())}"
docker("exec", "-T", "airflow", "airflow", "dags", "trigger", "flighteta", "--run-id", nom)
passage = f"http://localhost:8092/api/v2/dags/flighteta/dagRuns/{nom}"
cle = {"Authorization": "Bearer " + web("http://localhost:8092/auth/token")["access_token"]}
etat = attendre(lambda: (e := web(passage, **cle)["state"]) in ("success", "failed") and e, 1200)
taches = {x["task_id"]: x["state"] for x in web(passage + "/taskInstances", **cle)["task_instances"]}
verifier("DAG terminé", etat == "success", taches)

print("6. Ce que voit l'utilisateur")
seances = web("http://localhost:8095/api/sessions")
verifier("Site 3D : positions", len(web(f"http://localhost:8095/api/positions?publie=0&debut={seances[0]['fin'] - 120}&fin={seances[0]['fin']}")) > 50)
bilan = web("http://localhost:8095/api/bilan")
verifier("Site 3D : bilan prédit / réel", bilan, f"{len(bilan)} vols")
verifier("Catalogue", len({l["nom"] for l in web("http://localhost:8095/api/catalogue")}) == 10)
panneaux = json.loads((RACINE / "grafana/flux.json").read_text(encoding="utf8"))["panels"]
r = web("http://localhost:8094/api/ds/query", {"from": "now-1h", "to": "now", "queries":
    [{**p["targets"][0], "refId": str(p["id"]), "intervalMs": 1000, "maxDataPoints": 500} for p in panneaux]})["results"]
verifier("Grafana : toutes les requêtes", all("error" not in x for x in r.values()), len(r))
jeton = web("http://localhost:8093/api/v1/security/login", {"username": "admin", "password": ENV["SUPERSET_PASSWORD"], "provider": "db"})["access_token"]
cle = {"Authorization": "Bearer " + jeton}
tables = web("http://localhost:8093/api/v1/dataset/", **cle)["result"]
compte = {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "n"}
lignes = [web("http://localhost:8093/api/v1/chart/data", {"datasource": {"id": x["id"], "type": "table"}, "queries": [{"metrics": [compte]}]},
              **cle)["result"][0]["data"][0]["n"] for x in tables]
verifier("Superset : tous les graphiques ont des données", len(lignes) == 8 and all(lignes), lignes)
cube, poses = sql("SELECT (SELECT atterrissages FROM cube_atterrissages WHERE heure IS NULL AND compagnie IS NULL AND type IS NULL), "
                  "(SELECT count(*) FROM atterrissages)", "lecteur", "gold").split()
verifier("Le total du cube est égal au nombre d'atterrissages", cube == poses, poses)

print("7. Sécurité")
verifier("Le compte des dashboards ne peut pas modifier", "denied" in sql("DELETE FROM positions", "lecteur", "gold"))
verifier("Le compte des dashboards ne voit pas les agents", "denied" in sql("SELECT * FROM agents", "lecteur", "aeroport"))
ports = docker("ps", "--format", "{{.Ports}}")
verifier("Rien n'est ouvert vers l'extérieur du PC", "0.0.0.0" not in ports and "[::]:" not in ports)

print(f"\n{sum(resultats)} vérifications réussies sur {len(resultats)}")
raise SystemExit(not all(resultats))
