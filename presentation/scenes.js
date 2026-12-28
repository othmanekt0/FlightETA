// Toutes les valeurs du vol AFR78UC sont réelles (28 décembre 2026). Le planning (porte, agent) est fictif.
const json = (lignes, d = 1) => `<pre>${lignes.map((l, k) => `<span class="l a" style="--d:${d + k * .25}">${l}</span>`).join("")}</pre>`;
const table = (tete, lignes, d = 1) => `<table><tr>${tete.map(t => `<th>${t}</th>`).join("")}</tr>${lignes.map((l, k) => `<tr class="a" style="--d:${d + k * .5}">${l.map(c => `<td>${c}</td>`).join("")}</tr>`).join("")}</table>`;
const carte = (titre, corps, d = 1, c = "a") => `<div class="carte ${c}" style="--d:${d}"><div class="titre">${titre}</div>${corps}</div>`;
const barre = (nom, valeur, max, couleur, d) => `<div>${nom} <b>${String(valeur).replace(".", ",")} min</b></div><div class="jauge pousse" style="--d:${d};width:${valeur / max * 100}%;background:${couleur}"></div>`;

const SCENES = [
{ arret: 0, titre: "FlightETA : dans combien de minutes cet avion va-t-il atterrir ?", sur: "Projet Processus Décisionnel Big Data",
  scene: `<div class="rang" style="margin-top:50px">${carte("Le vol", `<div class="gros or">AFR78UC</div>Airbus A320, vers Paris-CDG`, .8)}${carte("Notre prédiction à 12:06:02", `<div class="gros">12,6 min</div>à 67 km de l'aéroport`, 1.6)}${carte("La réalité", `<div class="gros vert">12,5 min</div>constatée ensuite`, 2.6)}</div>
  <p class="a" style="--d:3.4;font-size:27px;margin-top:40px">On va suivre ce vol réel, du ciel jusqu'à l'écran, et voir ce que chaque partie du code en fait.</p>
  <p class="a gris" style="--d:3.8">TOUITAT KABBAJ Othmane · NAHHAL Abderrahmane · BARRA Mohammed</p>`,
  voix: "Voici FlightETA. Notre projet prédit, en direct, dans combien de minutes un avion va atterrir à Paris Charles de Gaulle. Pour comprendre comment ça marche, on va suivre un vol réel, AFR 78 UC, du ciel jusqu'à l'écran. À 67 kilomètres de l'aéroport, on a prédit 12 minutes 6. En réalité, il a mis 12 minutes 5." },

{ arret: 0, titre: "Le problème : des équipes au sol qui attendent, ou qui manquent", scene: `<div class="rang" style="margin-top:30px">
  ${carte("Où est l'avion ?", `<div class="gros">1</div>Les positions en direct<br><span class="gris">API adsb.lol, données réelles</span>`, .6)}
  ${carte("Quand va-t-il atterrir ?", `<div class="gros or">2</div>Le modèle de Machine Learning<br><span class="gris">le cœur du projet</span>`, 1.6)}
  ${carte("Qui doit se préparer ?", `<div class="gros">3</div>Le planning des portes et des agents<br><span class="gris">MySQL, données fictives</span>`, 2.6)}</div>
  <div class="carte a" style="--d:4;font-size:30px;margin-top:30px;text-align:center">« <b>AFR78UC</b> atterrit dans <em>12 min</em> : <b>agent 1</b>, va <b>porte E24</b>. »</div>`,
  voix: "À l'aéroport, si l'avion a douze minutes de retard, les bagagistes attendent pour rien. Notre plateforme répond donc à trois questions. Où est l'avion ? Quand va-t-il atterrir ? Et qui doit se préparer ? À la fin, on obtient une phrase simple, qui permet de décider." },

{ arret: 0, sur: "Étape 1 : l'ingestion", titre: "Toutes les 10 secondes, on photographie le ciel de Paris",
  texte: `<p><b>avions.py</b> demande à adsb.lol les avions à moins de 185 km de CDG. Il écarte les avions privés et militaires, puis ajoute <em>la source</em> et <em>l'heure</em>.</p>`, fichier: "ingestion/avions.py",
  code: ["reponse = requests.get(URL, timeout=15)", "avions = [a for a in reponse.json()[\"ac\"]", "          if vol_de_ligne(a)]        # filtre RGPD", "for a in avions:", "    message = {\"source\": \"adsb.lol\",", "               \"recu_a\": datetime.now(...).isoformat(),", "               \"avion\": a}"], montrer: [0, 2, 4, 5, 6],
  scene: `<div class="titre">Ce que l'API répond pour notre vol</div>` + json(['{ "hex": "392af2", "flight": "AFR78UC ",', '  "t": "A320", "alt_baro": 9700, "gs": 261.2,', '  "baro_rate": -1088, "dst": 36.386, ... }'], 1.5) +
    `<div class="titre a" style="--d:5">Ce que notre programme en fait</div>` + json(['{ <em>"source": "adsb.lol",</em>', '  <em>"recu_a": "2026-12-28T12:06:02.795"</em>,', '  "avion": { "hex": "392af2", "flight": "AFR78UC ", ... } }'], 5.4),
  techno: ["API adsb.lol", "On pose une question sur Internet, elle répond avec la liste des avions.", "Donne la position, l'altitude et la vitesse de chaque avion.", "Des données réelles, en direct et gratuites (500 appels par jour)."],
  voix: "Première étape, l'ingestion. Toutes les dix secondes, le programme avions point p y demande à une API publique quels avions volent autour de Paris. Il écarte les avions privés et militaires, pour respecter la vie privée. Puis il emballe chaque avion dans un message, en ajoutant la source et l'heure de réception." },

{ arret: 1, sur: "Étape 2 : Kafka", titre: "Kafka range le message et garde l'ordre",
  texte: `<p>L'identifiant de l'avion sert de <em>clé</em>. Un même avion va toujours dans la même partition, donc ses positions restent dans l'ordre.</p>`, fichier: "ingestion/avions.py",
  code: ["kafka.produce(\"avions.positions\",", "              key=a[\"hex\"],", "              value=json.dumps(message))"], montrer: [0, 1, 2],
  scene: `<div class="titre">Topic avions.positions</div>
    ${carte("Partition 0", `<div class="rang"><span class="a gris" style="--d:1">...</span><span class="a gris" style="--d:1.2">n° 6228</span><span class="a gris" style="--d:1.4">n° 6229</span><span class="g or" style="--d:3"><b class="or">n° 6230 ✈ AFR78UC</b></span></div>`, .6)}
    <div class="rang">${carte("Partition 1", `<span class="gris">d'autres avions</span>`, .8)}${carte("Partition 2", `<span class="gris">d'autres avions</span>`, 1)}</div>
    <p class="a" style="--d:5">Clé <b>392af2</b> → partition <b>0</b>, message n° <b>6230</b>. Le vol y a laissé 78 messages, dans l'ordre.</p>`,
  techno: ["Kafka", "Une grande boîte aux lettres : chaque message est ajouté à la suite, dans un topic découpé en partitions.", "Reçoit les avions et le planning, et les garde 7 jours.", "Si Spark s'arrête, rien n'est perdu. On peut aussi tout relire : c'est la base de Kappa."],
  voix: "Le message arrive dans Kafka. C'est une grande boîte aux lettres, qui garde tous les messages dans l'ordre. Grâce à la clé, notre avion va toujours dans la partition zéro. Ici, il reçoit le numéro 6230. Si la suite de la chaîne s'arrête, le message attend, pendant sept jours." },

{ arret: 2, sur: "Étape 3 : le planning", titre: "En parallèle, l'aéroport prépare la porte et l'agent",
  texte: `<p><b>planning.py</b> joue le rôle de l'employé de l'aéroport. Il voit notre avion descendre, et écrit dans <b>MySQL</b>. Une fois sur dix, <em>la porte change</em>.</p>`, fichier: "ingestion/planning.py",
  code: ["sql.execute(\"INSERT INTO affectations ...\",", "    (vol, random.choice(PORTES), random.randint(1, 3)))", "if random.random() < 0.1:  # parfois, la porte change", "    sql.execute(\"UPDATE affectations SET porte = ...\")"], montrer: [0, 3],
  scene: `<div class="titre">Table affectations (données fictives)</div>` + table(["n°", "vol", "porte", "agent", "statut"], [["167", "<b>AFR78UC</b>", `<span class="barre">E22</span> <b class="a or" style="--d:5;display:inline-block">E24</b>`, "1", "PREVUE"]], 2) +
    carte("Le lien entre les deux mondes", `Le numéro de vol <em>AFR78UC</em> est le même dans le ciel et dans le planning. C'est lui qui permettra de les réunir.`, 6.2),
  techno: ["MySQL", "Une base de données classique, avec des tables et des lignes.", "Contient le planning, comme le logiciel d'un vrai aéroport.", "Une source réaliste, qui change tout le temps."],
  voix: "En même temps, il faut savoir qui s'occupe de cet avion. Un vrai planning d'aéroport est confidentiel, donc un petit simulateur joue le rôle de l'employé. Il voit que l'avion descend, et lui donne la porte E 22 et l'agent numéro 1. Puis la porte change : ce sera E 24." },

{ arret: 2, sur: "Étape 3 : le CDC", titre: "Debezium voit le changement, sans qu'on lui demande rien",
  texte: `<p>MySQL note chaque changement dans un journal. Debezium le lit, et envoie à Kafka <em>l'avant et l'après</em>.</p>`, fichier: "cdc/connecteur.json",
  code: ["\"database.include.list\": \"aeroport\",", "\"topic.prefix\": \"cdc\",", "\"column.exclude.list\": \"aeroport.agents.nom,", "   aeroport.agents.email,aeroport.agents.telephone\""], montrer: [0, 2, 3],
  scene: `<div class="titre">Topic cdc.aeroport.affectations</div>` + json(['n° 53  { "op": "c",', '         "before": null,', '         "after": { "vol": "AFR78UC", "porte": "E22" } }'], 1.5) + json(['n° 54  { "op": "<em>u</em>",', '         "before": { "vol": "AFR78UC", "porte": "<span class="barre">E22</span>" },', '         "after":  { "vol": "AFR78UC", "porte": "<em>E24</em>" } }'], 3.5) +
    `<p class="a" style="--d:6">c = création, u = modification, d = suppression.<br>Le nom, l'email et le téléphone des agents <b>ne sortent jamais</b> de MySQL.</p>`,
  techno: ["Debezium", "Il lit le journal de MySQL (le binlog), ligne par ligne.", "Transforme chaque changement du planning en message Kafka.", "Il voit tout, même les suppressions et les changements faits pendant une panne."],
  voix: "C'est là que Debezium intervient. Il lit le journal de MySQL, et raconte chaque changement à Kafka. Le message 53 dit : affectation créée, porte E 22. Le message 54 dit : la porte passe de E 22 à E 24. Et pour protéger les agents, leur nom, leur email et leur téléphone ne sortent jamais de la base." },

{ arret: 3, sur: "Étape 4 : Bronze", titre: "Spark copie tout, sans rien changer",
  texte: `<p>Bronze, c'est <b>un carton de lettres fermées</b>. Les avions et le planning sont dans la même table, car on n'ouvre pas encore les messages.</p>`, fichier: "spark/bronze_silver.py",
  code: ["spark.readStream.format(\"kafka\")", "  .option(\"subscribe\", \"avions.positions,", "           cdc.aeroport.agents,cdc.aeroport.affectations\")", "  .selectExpr(\"topic\", \"CAST(value AS STRING) AS valeur\",", "     \"partition\", \"offset\", \"current_timestamp() AS ingere_a\")", "  .writeStream.format(\"delta\")   # vers /lake/bronze"], montrer: [0, 3, 5],
  scene: `<div class="titre">Table Bronze</div>` + table(["topic", "partition", "offset", "valeur"], [["avions.positions", "0", "6230", "{\"source\": \"adsb.lol\", ..."], ["cdc...affectations", "0", "53", "{\"op\": \"c\", ..."], ["cdc...affectations", "0", "54", "{\"op\": \"u\", ..."]], 2) +
    carte("Pourquoi garder les données brutes ?", "Si on trouve une erreur dans le nettoyage, on corrige le code et on recalcule tout. Rien n'est perdu.", 5),
  techno: ["Spark", "Il découpe les données en morceaux et les traite en parallèle, par petits lots.", "Copie, nettoie, entraîne le modèle et prédit.", "Un seul outil pour le direct et l'historique, et il supporte de gros volumes."],
  voix: "Spark lit maintenant Kafka, et copie tout dans une première table : Bronze. On n'ouvre pas encore les messages. C'est comme un carton de lettres fermées. Les avions et le planning sont ensemble, et la colonne topic dit d'où vient chaque lettre. Si on se trompe plus tard, on pourra toujours repartir d'ici." },

{ arret: 4, sur: "Étape 5 : la qualité", titre: "Great Expectations contrôle chaque ligne à l'entrée de Silver",
  texte: `<p>Une ligne correcte passe. Une ligne fausse part en <em>quarantaine</em>, avec la règle qu'elle n'a pas respectée.</p>`, fichier: "spark/qualite.py",
  code: ["ExpectColumnValuesToNotBeNull(column=\"altitude_m\"),", "ExpectColumnValuesToBeBetween(column=\"altitude_m\",", "        min_value=-500, max_value=15000),", "ExpectColumnValuesToBeBetween(column=\"vitesse_kmh\",", "        min_value=0, max_value=1300),"], montrer: [0, 1, 3],
  scene: carte("AFR78UC", `Altitude 2 957 m, vitesse 484 km/h <b class="vert a" style="--d:3;display:inline-block">✔ passe dans Silver</b>`, 1.5) +
    carte("Un message de test", `Altitude 30 480 m <b class="rouge a" style="--d:5;display:inline-block">✖ quarantaine</b><br><span class="gris a" style="--d:5.6;display:inline-block">altitude_m : to_be_between</span>`, 4) +
    `<p class="a" style="--d:7">Un avion faux ne bloque pas les 100 autres : on écarte la ligne, pas tout le lot.</p>`,
  techno: ["Great Expectations", "On écrit des règles (« l'altitude est entre −500 et 15 000 m »), il vérifie chaque ligne.", "Le contrôleur à l'entrée de Silver.", "Le modèle et les dashboards ne voient jamais de données absurdes."],
  voix: "Avant d'aller plus loin, chaque ligne est contrôlée par Great Expectations. Notre avion est à 2957 mètres, à 484 kilomètres heure : c'est normal, il passe. Mais un avion annoncé à trente mille mètres part en quarantaine, avec la raison du refus. On n'efface rien, pour pouvoir comprendre l'erreur." },

{ arret: 5, sur: "Étape 4 : Silver", titre: "Le message devient une ligne propre",
  texte: `<p>Spark <b>ouvre la lettre</b>, convertit les unités et enlève les doublons.</p>`, fichier: "spark/bronze_silver.py",
  code: ["F.from_json(\"valeur\", AVION)      # ouvrir la lettre", "trim(flight) AS vol", "try_cast(alt_baro ...) * 0.3048 AS altitude_m", "gs * 1.852 AS vitesse_kmh", "dst * 1.852 AS distance_km", ".dropDuplicates([\"hex\", \"position_a\"])"], montrer: [0, 1, 2, 3, 4, 5],
  scene: table(["Avant (Bronze)", "", "Après (Silver)"], [["flight \"AFR78UC \"", "→", "vol <b>AFR78UC</b>"], ["alt_baro 9700 pieds", "→", "altitude <b>2 957 m</b>"], ["gs 261,2 nœuds", "→", "vitesse <b>484 km/h</b>"], ["dst 36,386 milles", "→", "distance <b>67,4 km</b>"]], 3.6) +
    `<div class="rang">${carte("Un avion", "Chaque position <em>s'ajoute</em> : on veut tout le trajet.", 11)}${carte("Le planning", `La ligne est <em>remplacée</em> : <span class="barre">E22</span> <b>E24</b>. On veut la porte actuelle.`, 12)}</div>`,
  voix: "Maintenant, Spark ouvre la lettre. L'altitude en pieds devient des mètres, les nœuds deviennent des kilomètres heure, et les doublons disparaissent. Pour l'avion, chaque position s'ajoute aux précédentes, car on veut son trajet. Pour le planning, la porte E 24 remplace E 22, car on veut seulement la porte actuelle." },

{ arret: 5, sur: "Sous le capot", titre: "Delta Lake : comment remplacer E22 par E24 dans un fichier qui ne se modifie pas ?",
  texte: `<p>Un fichier Parquet ne se modifie pas. Delta écrit <b>un nouveau fichier</b>, et note dans <em>un journal</em> lequel est valable.</p>`, fichier: "spark/bronze_silver.py",
  code: ["DeltaTable.forPath(spark, \".../silver/affectations\")", "  .merge(derniers, \"s.affectation_id = n.affectation_id\")", "  .whenMatchedDelete(\"n.op = 'd'\")        # supprimer", "  .whenMatchedUpdateAll()                 # remplacer", "  .whenNotMatchedInsertAll(\"n.op <> 'd'\") # ajouter"], montrer: [1, 3],
  scene: carte("Fichiers de données (.parquet)", `<div class="rang"><div class="a" style="--d:1.5">📄 ancien fichier<br><span class="barre">porte E22</span></div><div class="g" style="--d:3.5">📄 nouveau fichier<br><b class="or">porte E24</b></div></div>`, 1) +
    carte("Journal (_delta_log)", json(['remove : ancien fichier', '<em>add    : nouveau fichier</em>'], 5), 4.5) + `<p class="a" style="--d:7">Chaque écriture crée une <b>version</b>, comme dans Git. On peut relire une ancienne version.</p>`,
  techno: ["Delta Lake", "Des fichiers Parquet, plus un journal qui dit lesquels sont valables.", "Range Bronze, Silver et Gold.", "On peut modifier, supprimer et revenir en arrière, sans jamais lire une table à moitié écrite."],
  voix: "Mais comment remplacer la porte ? Les fichiers de Spark ne se modifient pas. La solution s'appelle Delta Lake. Il écrit un nouveau fichier avec la porte E 24, et note dans un journal que l'ancien n'est plus valable. Chaque écriture crée une version, un peu comme Git." },

{ arret: 6, sur: "Étape 7 : l'entraînement", titre: "Le modèle a appris avec des avions déjà posés",
  texte: `<p>On lui montre 4 jours de vols, soit <b>104 053 exemples</b> : « l'avion était ici, et il s'est posé 12 minutes plus tard ». Puis on le teste sur <em>2 jours qu'il n'a jamais vus</em>.</p>`, fichier: "spark/entrainement.py",
  code: ["modele = GBTRegressor(labelCol=\"minutes\", maxIter=40)", "recherche = CrossValidator(pipeline, numFolds=3,", "                foldCol=\"groupe\").fit(passe)", "mlflow.log_metrics({\"erreur_modele_min\": ...})", "mlflow.spark.log_model(meilleur, ...)"], montrer: [0, 1, 3, 4],
  scene: carte("Erreur moyenne sur 54 296 positions jamais vues", barre("Calcul simple : distance ÷ vitesse", 4.90, 4.9, "#5b6f94", 2.5) + barre("Notre modèle", 1.02, 4.9, "#3ddc84", 4), 1.5) +
    carte("Pourquoi un tel écart ?", "Le calcul simple croit que l'avion va tout droit, à vitesse constante. En vrai, il ralentit et fait un détour pour s'aligner sur la piste.", 6),
  techno: ["MLlib + MLflow", "MLlib construit 40 petits arbres de décision, chacun corrige les précédents. MLflow note chaque essai.", "MLlib apprend à prédire, MLflow garde le meilleur modèle.", "Un résultat mesuré et comparable, et on sait toujours quel modèle est utilisé."],
  voix: "Passons au cœur du projet : la prédiction. Le modèle a étudié cent quatre mille situations, avec leur réponse. Il est composé de quarante petits arbres de décision, qui se corrigent l'un après l'autre. Sur deux jours qu'il n'avait jamais vus, il se trompe d'environ une minute, contre presque cinq pour un calcul simple. MLflow garde la trace de chaque essai." },

{ arret: 6, sur: "Étape 7 : la prédiction en direct", titre: "AFR78UC passe dans le modèle : 12,6 minutes",
  texte: `<p>À chaque nouvelle position, le modèle regarde <b>8 informations</b>, et donne les minutes restantes.</p>`, fichier: "spark/prediction.py",
  code: ["MODELE = mlflow.spark.load_model(", "    \"models:/flighteta@production\")", "resultat = MODELE.transform(lot) ...", "    .join(planning, \"vol\", \"left\")   # la porte et l'agent", "publier(resultat, \"positions\")     # vers les écrans"], montrer: [0, 2, 3, 4],
  scene: `<div class="rang">${carte("Ce qu'il regarde", "67,4 km de CDG<br>2 957 m d'altitude<br>484 km/h, descend<br>position et direction", 1.5)}${carte("Ce qu'il répond", `<div class="gros or">12,6 min</div>`, 3.2, "g")}</div>` +
    table(["Heure", "Distance", "Prédit", "Réel", "Calcul simple"], [["12:06:02", "67,4 km", "<b>12,6</b>", "12,5", "8,4"], ["12:12:31", "32,4 km", "<b>6,0</b>", "6,0", "5,0"], ["12:16:45", "8,9 km", "<b>1,8</b>", "1,8", "2,1"]], 5),
  voix: "Revenons à notre vol. Il est à 67 kilomètres, il descend. Le modèle répond : 12 minutes 6. Le calcul simple, lui, disait 8 minutes 4, et l'équipe serait arrivée quatre minutes trop tôt. Au même moment, Spark ajoute la porte et l'agent, grâce au numéro de vol. Et plus l'avion approche, plus la prédiction est précise." },

{ arret: 7, sur: "Étape 6 : Gold", titre: "12:18:31, l'avion atterrit. Gold répond aux questions",
  texte: `<p>On ne reçoit jamais « il s'est posé ». On le <em>déduit</em> : il est bas, aligné sur la piste, il descend, puis on ne le voit plus.</p>`, fichier: "spark/regles.py et spark/gold.py",
  code: ["WHERE altitude_m < 600 AND distance_km < 12", "  AND montee_m_min < 0 AND abs(cap % 180 - 85) < 10", "  AND suivante IS NULL  -- on ne le revoit plus", "", "SELECT heure, compagnie, type, count(*) ...", "GROUP BY CUBE (heure, compagnie, type)"], montrer: [0, 1, 2, 5],
  scene: carte("Table atterrissages", "<b>AFR78UC</b>, A320, posé vers <em>12:18:31</em> (heure estimée)", 2) + `<div class="titre a" style="--d:5">Table cube_atterrissages : tous les totaux, déjà calculés</div>` +
    table(["heure", "compagnie", "type", "atterrissages"], [["12 h", "toutes", "tous", "<b>14</b>"], ["12 h", "AFR", "tous", "<b>5</b>"]], 5.6) + `<p class="a" style="--d:7.5">Notre vol compte dans chacune de ces lignes.</p>`,
  techno: ["Spark SQL", "On écrit des requêtes SQL sur les tables Delta. CUBE calcule tous les totaux d'un coup.", "Crée les tables prêtes à lire : atterrissages, approches, cube, évaluation.", "Une seule requête répond à toutes les questions : par heure, par compagnie, par type."],
  voix: "À 12 heures 18, notre avion disparaît du radar, bas et aligné sur la piste. On en déduit qu'il s'est posé. Dans la couche Gold, Spark SQL compte les atterrissages sous trois dimensions : l'heure, la compagnie et le type d'avion. C'est ce qu'on appelle un cube. Tous les totaux sont prêts." },

{ arret: 7, sur: "Étape 8 : l'automatisation", titre: "Airflow lance tout, dans le bon ordre",
  texte: `<p>Toutes les heures, Airflow lance 5 tâches. Si l'une échoue, <em>les suivantes ne partent pas</em>.</p>`, fichier: "dags/flighteta.py",
  code: ["with DAG(\"flighteta\", schedule=\"@hourly\", ...):", "    ...", "    ingestion >> gold >> controle", "              >> conservation >> modele"], montrer: [0, 2, 3],
  scene: ["Vérifier que Debezium fonctionne", "Calculer Gold", "Contrôler : le total du cube est-il juste ?", "Appliquer le RGPD : effacer après 30 jours", "Réentraîner le modèle (le dimanche)"].map((t, k) => `<div class="carte a" style="--d:${1.5 + k * 1.1};padding:9px 20px"><b class="vert a" style="--d:${2.2 + k * 1.1};display:inline-block">✔</b> ${k + 1}. ${t}</div>`).join(""),
  techno: ["Airflow", "On décrit les tâches et leur ordre dans un DAG, il les lance et les surveille.", "Le chef d'orchestre de la plateforme.", "Personne n'a rien à lancer à la main, et chaque échec est visible."],
  voix: "Qui lance tout ça ? Airflow, le chef d'orchestre. Toutes les heures, il vérifie l'ingestion, calcule Gold, contrôle le résultat, et efface les vieilles données. Le dimanche, il réentraîne le modèle. Le nouveau ne remplace l'ancien que s'il fait aussi bien, ou mieux." },

{ arret: 8, sur: "Étape 9 : la restitution", titre: "Trois écrans pour trois besoins",
  scene: `<div class="rang">${[["Superset", "Pour décider", "Les heures chargées, les vols sans équipe, l'erreur du modèle.", "superset.jpg"], ["Grafana", "Pour surveiller", "Le flux est-il vivant ? Rouge s'il s'arrête.", "grafana.jpg"], ["Site 3D (CesiumJS)", "Pour voir", "Les vrais avions, avec leurs minutes restantes.", "site.jpg"]].map((c, k) => carte(c[1], `<img src="${c[3]}" alt="Capture d'écran de ${c[0]}" style="width:100%;height:215px;object-fit:cover;object-position:top;border-radius:8px"><div style="font-size:27px;font-weight:700">${c[0]}</div>${c[2]}`, .8 + k * 2.2)).join("")}</div>
    <p class="a" style="--d:8;font-size:24px">Les trois lisent la même base de service, avec un compte qui <b>ne peut rien modifier</b>.</p>`,
  techno: ["Restitution", "Spark publie ses résultats dans une petite base MySQL, que les écrans interrogent.", "Superset pour le métier, Grafana pour le direct, le site 3D pour la démo.", "Chacun voit l'information dont il a besoin, sans toucher au lac de données."],
  voix: "Enfin, les écrans. Superset aide à décider : quelles heures sont chargées, quels vols n'ont pas d'équipe. Grafana surveille la plateforme en direct, et passe au rouge si le flux s'arrête. Et notre site en trois dimensions montre les vrais avions, avec leurs minutes restantes." },

{ arret: 8, sur: "Étape 10 : la gouvernance", titre: "Les données personnelles sont protégées du début à la fin",
  texte: `<p>Un agent quitte l'entreprise et demande l'effacement de ses données. Une suppression dans MySQL et une commande suffisent.</p>`, fichier: "spark/rgpd.py",
  code: ["DELETE FROM delta.`/lake/bronze`", "WHERE topic LIKE 'cdc.%'", "  AND 3 IN (... '$.before.agent_id',", "            ... '$.after.agent_id')"], montrer: [0, 2],
  scene: table(["Protection", "Où"], [["Avions privés et militaires écartés", "avant Kafka"], ["Nom, email, téléphone jamais copiés", "Debezium"], ["Compte en lecture seule", "écrans"], ["Effacement après 30 jours", "Airflow, chaque heure"], ["Droit à l'effacement", "Silver, Bronze, quarantaine"], ["Catalogue : origine, sens, durée de chaque table", "site web"]], 1.5),
  voix: "Et les données personnelles ? Elles sont protégées partout. Les avions privés n'entrent jamais. Les noms des agents ne quittent pas MySQL. Les vieilles données sont effacées après trente jours. Et si un agent demande l'effacement, une suppression dans MySQL et une commande suffisent. Un catalogue décrit chaque table et son origine." },

{ arret: 1, sur: "L'architecture Kappa", titre: "Et si on change une règle ? On rejoue Kafka",
  texte: `<p><b>Un seul chemin</b> pour le direct et l'historique. On change la règle, et on relit les messages dans un autre dossier, sans toucher à la production.</p>`, fichier: "Terminal",
  code: ["docker compose run --rm", "  -e LAC=/lake/rejeu", "  -e DISTANCE_MAX=100", "  spark .../spark-submit /app/bronze_silver.py"], montrer: [1, 2],
  scene: carte("Règle actuelle : avions à moins de 190 km", `<div class="gros">36 065</div>positions dans Silver`, 1.5) + carte("Nouvelle règle : moins de 100 km, après le rejeu", `<div class="gros or">20 049</div>positions dans Silver`, 4, "g"),
  techno: ["Kappa", "Tout est un flux. Pour recalculer, on relit le flux depuis le début.", "Notre architecture, avec les couches Bronze, Silver et Gold.", "Un seul code à écrire. Avec Lambda, il en faudrait deux qui donnent le même résultat."],
  voix: "Pourquoi une architecture Kappa ? Parce qu'il n'y a qu'un seul chemin. Si on change une règle, il suffit de relire Kafka depuis le début. Ici, on a gardé seulement les avions à moins de cent kilomètres, et recalculé toute la table, dans un autre dossier, sans toucher à la production." },

{ arret: 8, titre: "Ce qu'il faut retenir", scene: `<div class="rang">${carte("Erreur moyenne", `<div class="gros vert">1,02 min</div>contre 4,90 pour le calcul simple`, .6)}${carte("Données étudiées", `<div class="gros">3 330</div>atterrissages sur 6 jours, dans les 2 sens`, 1.6)}${carte("Du ciel à l'écran", `<div class="gros">≈ 1 min</div>sur un seul PC`, 2.6)}</div>
  <div class="carte a" style="--d:4"><div class="titre">Nos limites, en toute honnêteté</div>
  L'heure d'atterrissage est estimée, à environ une minute près. · La destination est inconnue : un avion peut aller à Orly. · Le planning est fictif. · L'API limite le direct à environ 80 minutes par jour.</div>
  <p class="a" style="--d:5.5;font-size:30px;text-align:center;margin-top:20px">« On suit les avions en direct, on prédit quand ils atterrissent,<br>et on prévient l'équipe au sol au bon moment. »</p>`,
  voix: "En résumé : notre modèle se trompe d'environ une minute, contre presque cinq pour un calcul simple. Il y a des limites : l'heure d'atterrissage est estimée, la destination est inconnue, et le planning est fictif. Mais toute la chaîne fonctionne. On suit les avions en direct, on prédit quand ils atterrissent, et on prévient l'équipe au sol, au bon moment. Merci de votre attention." },
];
