# FlightETA

[![Tests](https://github.com/othmanekt0/FlightETA/actions/workflows/tests.yml/badge.svg)](https://github.com/othmanekt0/FlightETA/actions/workflows/tests.yml)
![Spark 4](https://img.shields.io/badge/Spark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Kafka 4](https://img.shields.io/badge/Kafka-4.3-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-4.0-00ADD4)
![Airflow 3](https://img.shields.io/badge/Airflow-3.1-017CEE?logo=apacheairflow&logoColor=white)

**Prédire en direct dans combien de minutes les avions vont atterrir à Paris-CDG, pour que l'équipe au sol soit prête au bon moment.**

Sur deux jours de vols jamais vus, le modèle se trompe en moyenne de **1,02 minute**. Le calcul simple « distance ÷ vitesse » se trompe de **4,90 minutes**.

![Des avions en approche de Paris-CDG dans le site 3D, avec les minutes restantes](docs/demo.gif)

*Le site 3D, en rejeu accéléré 10 fois. Les avions sont réels. Les portes et les agents sont fictifs. Vols : adsb.lol (ODbL). Carte : © OpenStreetMap.*

> **In English.** FlightETA predicts, live, how many minutes remain before each aircraft lands at Paris-CDG, so ground crews are ready on time. Real ADS-B positions and a simulated gate schedule (MySQL + Debezium CDC) meet in Kafka. Spark Structured Streaming cleans them through Bronze, Silver and Gold Delta tables, and a gradient-boosted model served from MLflow makes the prediction. On two held-out days the mean error is **1.02 min, versus 4.90 min** for distance ÷ speed. Airflow runs the hourly jobs; Superset, Grafana and a 3D CesiumJS site show the results.

Projet étudiant de Processus Décisionnel en Big Data, par Othmane TOUITAT KABBAJ, Abderrahmane NAHHAL et Mohammed BARRA. Professeure : Fadwa FATHI.

## Sommaire

- [Le projet en bref](#le-projet-en-bref)
- [Le problème et la décision](#le-problème-et-la-décision)
- [Architecture](#architecture)
- [Suivre un vrai vol, étape par étape](#suivre-un-vrai-vol-étape-par-étape)
- [Bronze, Silver et Gold](#bronze-silver-et-gold)
- [Les technologies](#les-technologies)
- [Le modèle et ses résultats](#le-modèle-et-ses-résultats)
- [Qualité des données](#qualité-des-données)
- [RGPD et sécurité](#rgpd-et-sécurité)
- [Les écrans](#les-écrans)
- [Vidéo et présentation](#vidéo-et-présentation)
- [Installer](#installer)
- [Lancer](#lancer)
- [Faire la démonstration](#faire-la-démonstration)
- [Rejouer Kafka](#rejouer-kafka)
- [Tester](#tester)
- [Les dossiers](#les-dossiers)
- [Répartition du travail](#répartition-du-travail)
- [Limites](#limites)
- [Sources et licences](#sources-et-licences)

## Le projet en bref

1. Toutes les 10 secondes environ, un programme demande la position des avions autour de Paris.
2. Chaque position est contrôlée, nettoyée et enregistrée.
3. Un modèle, entraîné sur des vols passés, prédit les minutes avant l'atterrissage.
4. La prédiction est reliée à une porte et à un agent, grâce au numéro de vol.
5. Trois écrans montrent le résultat.

| En chiffres | |
|---|---|
| Vols étudiés pour créer et tester le modèle | 3 330 atterrissages sur 6 jours |
| Erreur moyenne sur 2 jours jamais vus | 1,02 min, contre 4,90 pour le calcul simple |
| Délai entre le ciel et l'écran | Environ une minute |
| Test de bout en bout | 24 vérifications réussies sur 24 |
| Matériel | Un seul PC, avec 8 Go de mémoire pour Docker |

**À savoir avant de lire la suite :** les positions des avions sont réelles. Les portes, les agents et les affectations sont **fictifs**, car le vrai planning d'un aéroport est confidentiel. L'heure d'atterrissage « réelle » est elle-même **estimée**, à environ une minute près.

## Le problème et la décision

Les bagagistes, les agents de piste et l'accueil doivent être prêts quand l'avion arrive.

- **Trop tôt**, ils attendent pour rien, alors qu'un autre vol a besoin d'eux.
- **Trop tard**, les passagers patientent et l'avion repart en retard.

L'horaire affiché ne suffit pas. Un avion peut ralentir, attendre son tour ou faire un détour pour s'aligner sur la piste.

| | |
|---|---|
| **Question** | Dans combien de minutes cet avion va-t-il atterrir ? |
| **Décision aidée** | Quelle équipe envoyer, à quelle porte, et dans quel ordre ? |
| **Réponse obtenue** | « AFR78UC atterrit dans 12 minutes, agent 1, porte E24. » |

## Architecture

![Schéma de l'architecture, des sources aux écrans](docs/architecture.png)

Il y a deux sources. L'une dit **quand** l'avion arrive, l'autre dit **qui** s'en occupe. Elles se rejoignent dans Kafka, puis Spark les réunit grâce au numéro de vol.

Le projet combine deux idées :

- **L'architecture Kappa** : toutes les données en direct passent par un seul chemin, avec un seul code de nettoyage. Si une règle change, on relit les messages gardés dans Kafka. L'autre solution, appelée Lambda, demande deux codes : un pour le direct et un pour l'historique.
- **L'architecture médaillon** : les données sont rangées en trois couches, de la plus brute à la plus utile. Ce sont Bronze, Silver et Gold.

Une exception : les 6 jours qui servent à l'entraînement sont lus dans des fichiers, pas dans Kafka. Ils passent par le même filtre de vie privée et les mêmes conversions d'unités.

## Suivre un vrai vol, étape par étape

Voici le parcours réel du vol **AFR78UC**, un Airbus A320 d'Air France, le 28 décembre 2026. Les heures sont en UTC. Seuls la porte et l'agent sont fictifs. Dans les extraits de code, `...` remplace une partie coupée.

| Heure | Ce qui se passe |
|---|---|
| 12:05:43 | Le simulateur donne au vol la porte E22 et l'agent 1, puis change la porte pour E24 |
| 12:05:44 | Debezium envoie ces deux changements dans Kafka |
| 12:06:02 | L'avion est vu à 67,4 km de CDG |
| Juste après | Le modèle prédit **12,6 minutes** |
| 12:18:31 | Atterrissage détecté, soit **12,5 minutes** après la position |

### 1. Demander où sont les avions

`avions.py` interroge l'API adsb.lol, un service en ligne gratuit. Il garde les avions de ligne à moins de 185 km de CDG et écarte les avions privés et militaires.

```python
# ingestion/avions.py
avions = [a for a in reponse.json()["ac"] if vol_de_ligne(a)]
```

Pour notre vol, l'API répond, entre autres :

```json
{ "hex": "392af2", "flight": "AFR78UC ", "t": "A320", "alt_baro": 9700, "gs": 261.2, "baro_rate": -1088, "dst": 36.386 }
```

### 2. Envoyer la position dans Kafka

Kafka est une boîte aux lettres qui garde les messages dans l'ordre. Le programme ajoute la source et l'heure, puis envoie le message.

```python
# ingestion/avions.py
message = {"source": "adsb.lol", "recu_a": datetime.now(timezone.utc).isoformat(), "avion": a}
kafka.produce("avions.positions", key=a["hex"], value=json.dumps(message))
```

La clé `hex` est l'identifiant de l'avion. Grâce à elle, les positions d'un même avion restent dans l'ordre. Ici, le message est rangé dans la partition 0 (une partie de la boîte aux lettres), avec le numéro 6230.

### 3. Suivre le planning

`planning.py` joue le rôle de l'employé de l'aéroport. Quand un avion descend, il lui donne une porte et un agent au hasard, dans une base MySQL. Une fois sur dix, il tire ensuite une nouvelle porte.

```python
# ingestion/planning.py
sql.execute("INSERT INTO affectations (vol, porte, agent_id, statut) VALUES (%s, %s, %s, 'PREVUE')",
            (vol, random.choice(PORTES), random.randint(1, 3)))
if random.random() < 0.1:  # parfois, la porte change
```

Debezium lit le journal de MySQL et envoie chaque changement dans Kafka, avec l'état avant et après. Cette méthode s'appelle le CDC (*Change Data Capture*, capture des changements).

```json
{ "op": "u",
  "before": { "affectation_id": 167, "vol": "AFR78UC", "porte": "E22", "agent_id": 1, "statut": "PREVUE" },
  "after":  { "affectation_id": 167, "vol": "AFR78UC", "porte": "E24", "agent_id": 1, "statut": "PREVUE" } }
```

`"op": "u"` veut dire *update* : une modification.

### 4. Tout copier dans Bronze

Spark lit Kafka et copie chaque message sans le changer. Si le nettoyage contient une erreur, on pourra repartir de cette copie.

```python
# spark/bronze_silver.py
.selectExpr("topic", "CAST(value AS STRING) AS valeur", "partition", "offset", "current_timestamp() AS ingere_a")
```

### 5. Contrôler et nettoyer pour Silver

Spark ouvre le message et convertit les unités. Great Expectations contrôle ensuite chaque ligne, puis Spark enlève les doublons.

```python
# spark/bronze_silver.py
"try_cast(replace(alt_baro, 'ground', '0') AS DOUBLE) * 0.3048 AS altitude_m",
"gs * 1.852 AS vitesse_kmh", "baro_rate * 0.3048 AS montee_m_min", "dst * 1.852 AS distance_km"))
```

| Reçu | Dans Silver |
|---|---|
| 9 700 pieds | 2 957 m |
| 261,2 nœuds | 484 km/h |
| 36,386 milles nautiques | 67,4 km |

Une position **s'ajoute** aux précédentes, car on veut tout le trajet. Une affectation **remplace** l'ancienne, car seule la porte actuelle compte : E24 remplace E22.

```python
# spark/bronze_silver.py
.whenMatchedDelete("n.op = 'd'").whenMatchedUpdateAll()
.whenNotMatchedInsertAll("n.op <> 'd'").execute())
```

### 6. Prédire

Chaque nouvelle position passe dans le modèle. Spark ajoute ensuite la porte et l'agent.

```python
# spark/prediction.py
MODELE = mlflow.spark.load_model("models:/flighteta@production")
...
.join(planning, "vol", "left")
```

Une prédiction est affichée seulement si l'avion vole à moins de 4 000 m et descend.

| Heure | Distance | Prédit | Constaté | Calcul simple |
|---|---|---|---|---|
| 12:06:02 | 67,4 km | **12,6 min** | 12,5 min | 8,4 min |
| 12:08:29 | 53,4 km | **11,1 min** | 10,0 min | 7,0 min |
| 12:12:31 | 32,4 km | **6,0 min** | 6,0 min | 5,0 min |
| 12:16:45 | 8,9 km | **1,8 min** | 1,8 min | 2,1 min |

Avec le calcul simple, l'équipe serait arrivée environ quatre minutes trop tôt.

### 7. Détecter l'atterrissage et compter dans Gold

Aucun message ne dit « l'avion s'est posé ». On le déduit : l'avion est bas, proche, aligné sur les pistes et il descend. Puis on ne le voit plus en vol pendant 30 minutes.

```sql
-- spark/regles.py
WHERE altitude_m < 600 AND distance_km < 12 AND montee_m_min < 0 AND abs(cap % 180 - 85) < 10
  AND (suivante IS NULL OR suivante > position_a + INTERVAL 30 MINUTES)
```

Gold calcule ensuite un **cube** : le nombre d'atterrissages par heure, par compagnie et par type d'avion, avec tous les totaux.

```sql
-- spark/gold.py
GROUP BY CUBE (date_trunc('hour', atterri_a), compagnie, type)
```

### 8. Afficher

Les résultats sont copiés dans une petite base MySQL, appelée base de service. Superset, Grafana et le site 3D la lisent, sans pouvoir la modifier.

## Bronze, Silver et Gold

| Couche | Contenu | Pourquoi |
|---|---|---|
| **Bronze** | Les messages bruts, avec leur origine et leur heure d'arrivée | Pouvoir tout recalculer en cas d'erreur |
| **Silver** | Positions, agents et affectations : lignes contrôlées, bonnes unités, sans doublon | Une base propre pour le modèle et les calculs |
| **Gold** | Atterrissages, prédictions, approches, cube, évaluation | Des tables prêtes à lire |
| **Quarantaine** (à part) | Les lignes refusées, avec la règle non respectée | Comprendre l'erreur sans bloquer les autres lignes |

<details>
<summary><b>Le détail des 10 tables</b></summary>

| Table | Contenu | Vient de | Conservation |
|---|---|---|---|
| `bronze` | Messages bruts, tels que reçus | Kafka | 30 jours |
| `quarantaine` | Lignes refusées, avec la règle | `bronze` | 30 jours |
| `silver/positions` | Positions propres, sans doublon | `bronze` | 30 jours |
| `silver/agents` | Numéro et métier des agents, sans nom ni contact | `bronze` | Jusqu'à l'effacement |
| `silver/affectations` | État actuel du planning | `bronze` | Jusqu'à l'effacement |
| `gold/predictions` | Minutes prédites avant l'atterrissage | `silver/positions` et modèle | 30 jours |
| `gold/atterrissages` | Atterrissages détectés | `silver/positions` | Recalculé |
| `gold/approches` | Avions en approche, avec porte et agent | Prédictions et planning | Recalculé |
| `gold/cube_atterrissages` | Atterrissages par heure, compagnie et type | `gold/atterrissages` | Recalculé |
| `gold/evaluation` | Prédiction comparée à l'atterrissage | Prédictions et atterrissages | Recalculé |

Le même catalogue, avec chaque colonne expliquée, est consultable sur le site 3D.

</details>

## Les technologies

| Outil | Son rôle ici | Ce qu'il apporte |
|---|---|---|
| **Docker Compose** | Lance les 13 services avec une commande | La même installation sur chaque PC |
| **Kafka** | Reçoit les messages et les garde 7 jours | Si Spark s'arrête, les messages attendent. On peut aussi tout relire |
| **Debezium** | Envoie chaque changement de MySQL dans Kafka | Voit tout, même les suppressions, sans interroger les tables |
| **Spark** | Copie, nettoie, entraîne et prédit | Un seul outil pour le direct et l'historique. Peut s'étendre à plusieurs machines |
| **Delta Lake** | Range Bronze, Silver et Gold | Permet de modifier et de supprimer des lignes de façon sûre |
| **Great Expectations** | Contrôle les lignes à l'entrée de Silver | Des règles lisibles, et la liste des lignes fausses |
| **MLlib** | Entraîne le modèle | La bibliothèque de Machine Learning de Spark, donc rien à ajouter |
| **MLflow** | Note chaque entraînement et garde les modèles | On sait toujours quel modèle est utilisé |
| **Airflow** | Lance les calculs chaque heure, dans l'ordre | Un échec arrête la suite et reste visible |
| **MySQL** | Contient le planning fictif et la base de service | Une source réaliste, et des écrans rapides |
| **Superset** | Tableau de bord métier | Aide à décider |
| **Grafana** | Surveillance en direct | Montre tout de suite si le flux s'arrête |
| **CesiumJS** | Affiche les avions en 3D dans le navigateur | Rend le résultat facile à comprendre |

<details>
<summary><b>Ce qu'Airflow fait chaque heure</b></summary>

```python
# dags/flighteta.py
ingestion >> gold >> controle >> conservation >> modele
```

1. **Vérifier l'ingestion** : Debezium fonctionne-t-il ?
2. **Calculer Gold**, le catalogue et la base de service.
3. **Contrôler Gold** : le total du cube est-il égal au nombre d'atterrissages ? L'erreur du modèle est-elle inférieure à 3 minutes ?
4. **Appliquer le RGPD** : effacer les données de plus de 30 jours.
5. **Réentraîner le modèle** : seulement le dimanche à 3 h (UTC), ou à la demande.

Une tâche qui échoue est relancée une fois. Si elle échoue encore, les suivantes ne partent pas.

Bronze, Silver et la prédiction ne dépendent pas d'Airflow : ils tournent en continu dans Spark.

</details>

## Le modèle et ses résultats

**Ce qu'il apprend.** Un exemple est une position d'avion et sa réponse : le nombre de minutes avant l'atterrissage. Le modèle apprend sur 4 jours (104 053 exemples). Il est testé sur 2 autres jours, qu'il n'a jamais vus (54 296 exemples).

**Ce qu'il regarde.** Huit informations : la distance, l'altitude, la vitesse, la montée ou la descente, la position à l'est et au nord de CDG, et la direction de l'avion (en deux valeurs).

**Comment il marche.** Il enchaîne 40 petits arbres de décision. Chaque arbre corrige les erreurs des précédents. Cette méthode s'appelle *Gradient-Boosted Trees*.

```python
# spark/entrainement.py
modele = GBTRegressor(featuresCol="x", labelCol="minutes", predictionCol="prediction", maxIter=40, seed=42)
```

### Résultats

| Erreur moyenne | Distance ÷ vitesse | Notre modèle |
|---|---|---|
| **2 jours de test jamais vus** | 4,90 min | **1,02 min** |
| Ces mêmes jours, 10 dernières minutes de vol | 1,08 min | **0,33 min** |
| En direct (56 vols, 1 650 prédictions) | 2,27 min | **0,51 min** |

**Le chiffre à retenir est 1,02 minute.** Il porte sur plus d'un millier de vols et sur les deux sens d'atterrissage. Le chiffre du direct est plus bas surtout parce que les avions suivis étaient déjà proches.

Le calcul simple suppose une ligne droite à vitesse constante. Le modèle a appris que l'avion ralentit et contourne l'aéroport pour s'aligner sur la piste.

<details>
<summary><b>Les 6 jours, le choix des réglages et la fiabilité de la référence</b></summary>

Les avions se posent face au vent. Selon le vent, ils se posent vers l'est ou vers l'ouest, et le trajet change complètement. Nous avons donc pris trois jours de chaque sens.

| Jour (2026) | Sens | Atterrissages | Rôle |
|---|---|---|---|
| 4 novembre | Vers l'est | 590 | Entraînement |
| 12 novembre | Vers l'est | 601 | Entraînement |
| 25 novembre | Vers l'est | 547 | Test |
| 25 décembre | Vers l'ouest | 484 | Entraînement |
| 26 décembre | Vers l'ouest | 545 | Entraînement |
| 27 décembre | Vers l'ouest | 563 | Test |

**Réglages.** La profondeur des arbres (5 ou 7) est choisie en découpant les jours d'entraînement en trois parties. La valeur 7 est retenue. Toutes les positions d'un même vol restent dans la même partie, pour ne pas évaluer le modèle sur un vol qu'il connaît déjà.

**Mise en production.** Un nouveau modèle remplace l'ancien seulement si son erreur est inférieure ou égale.

**Fiabilité de la référence.** L'heure d'atterrissage est calculée avec la dernière distance et la dernière vitesse connues. Elle a été comparée à 356 avions captés en train de rouler sur la piste : l'écart va de −25 à +64 secondes. Le modèle ne peut pas être plus précis que cette référence.

</details>

## Qualité des données

Neuf règles sont appliquées à l'entrée de Silver :

| Données | Règles |
|---|---|
| Avions | Latitude, altitude, vitesse et distance obligatoires (4 règles) |
| Avions | Altitude entre −500 et 15 000 m, vitesse entre 0 et 1 300 km/h, distance entre 0 et 190 km (3 règles) |
| Planning | Porte obligatoire, et statut parmi `PREVUE`, `EN_COURS`, `TERMINEE` (2 règles) |

```python
# spark/qualite.py
gxe.ExpectColumnValuesToBeBetween(column="altitude_m", min_value=-500, max_value=15000),
```

Une ligne fausse part en quarantaine, avec la règle non respectée. Les autres lignes continuent : un avion mal reçu ne bloque pas les cent autres.

Ces contrôles ont révélé une erreur dans notre propre code : une altitude absente devenait 0, comme si l'avion était au sol. Nous l'avons corrigée, puis nous avons recalculé Silver depuis Bronze.

## RGPD et sécurité

Le RGPD est la loi européenne qui protège les données personnelles. Les agents sont fictifs, mais ils sont traités comme de vraies personnes.

| Risque | Protection |
|---|---|
| Un avion privé révèle les déplacements d'une personne | Avions privés et militaires écartés avant Kafka |
| Nom, email et téléphone des agents | Exclus par Debezium : ils ne quittent jamais MySQL |
| Données gardées trop longtemps | 30 jours dans les tables de positions et de messages, 7 jours dans Kafka |
| Un agent demande l'effacement | Suppression dans MySQL, puis une commande pour le reste |

L'effacement n'est pas instantané partout. Le **numéro** de l'agent, sans son nom, reste environ 7 jours dans Kafka et dans les anciennes versions des fichiers. Un rejeu lancé pendant ce délai fait réapparaître ces lignes : il faut alors relancer l'effacement.

**Sécurité :**

- Toutes les pages web sont accessibles depuis ce PC seulement (adresse `127.0.0.1`).
- Les mots de passe sont dans un fichier `.env`, qui n'est jamais envoyé sur Git.
- Les écrans utilisent un compte en lecture seule, qui ne voit pas la table des agents.

Pour une vraie mise en production, il faudrait ajouter le chiffrement des échanges, des comptes personnels sur Airflow, Grafana et MLflow, et un compte Debezium limité à la lecture.

## Les écrans

### Superset, pour décider

Les heures chargées, les compagnies, l'erreur du modèle, et surtout les vols en approche sans équipe.

![Tableau de bord métier dans Superset](presentation/superset.jpg)

### Grafana, pour surveiller

L'état du flux, mis à jour toutes les 10 secondes. Le premier indicateur passe au rouge si le flux s'arrête.

![Surveillance en direct dans Grafana](presentation/grafana.jpg)

### Le site 3D, pour voir

Les vrais avions, avec leurs minutes restantes, leur porte et leur agent. Un clic sur un avion permet de le suivre. Le direct est affiché avec 2 minutes 30 de retard, le temps du calcul. Le bouton « Rejouer ×10 » repasse le dernier enregistrement, même quand le direct est arrêté.

![Avions en approche dans le site 3D](presentation/site.jpg)

## Vidéo et présentation

Les deux suivent le vol AFR78UC, avec le code de chaque étape. GitHub n'exécute pas les pages HTML : il faut d'abord **télécharger le projet** (bouton vert **Code**, puis **Download ZIP**, ou `git clone`).

- **Vidéo** (moins de 7 minutes) : [`presentation/FlightETA_video.mp4`](presentation/FlightETA_video.mp4). Pour prendre seulement la vidéo, cliquer sur le lien puis sur le bouton de téléchargement.
- **Présentation interactive** : ouvrir [`presentation/index.html`](presentation/index.html) dans un navigateur, depuis le dossier téléchargé. Les flèches du clavier font avancer. Garder le dossier `presentation/` entier, car la page utilise ses autres fichiers.

Pour aller plus loin : le [rapport](livrables/Rapport_FlightETA.pdf), les [diapositives](livrables/Soutenance_FlightETA.pdf) et la [fiche de proposition](livrables/Fiche_Proposition_FlightETA.pdf).

## Installer

À faire une seule fois.

**Prérequis :** Docker Desktop avec 8 Go de mémoire, et environ 40 Go libres sur le disque. Python 3 est utile seulement pour le test.

**1.** Télécharger le projet et ouvrir un terminal dans son dossier.

**2.** Copier `.env.example` en `.env` et y choisir les mots de passe.

**3.** Télécharger l'historique et entraîner le modèle. Les 6 jours représentent environ 20 Go à télécharger ; seuls 120 Mo sont gardés.

> Ces commandes sont écrites pour PowerShell, Git Bash ou Linux, pas pour l'invite de commandes `cmd`.

```
docker compose up -d --build mlflow
docker compose run --rm --no-deps avions sh -c 'for j in 2026.11.04 2026.11.12 2026.11.25 2026.12.25 2026.12.26 2026.12.27; do python historique.py $j; done'
docker compose run --rm spark /opt/spark/bin/spark-submit /app/entrainement.py
```

## Lancer

```
docker compose --profile direct up -d --build
```

Attendre environ 3 minutes. Le tableau de bord Superset apparaît après le premier calcul de Gold.

| Page | Adresse |
|---|---|
| Site 3D et catalogue de données | http://localhost:8095 |
| Superset (compte `admin`, mot de passe dans `.env`) | http://localhost:8093 |
| Grafana | http://localhost:8094 |
| Airflow | http://localhost:8092 |
| MLflow | http://localhost:8091 |
| Kafka UI (pour voir les messages) | http://localhost:8090 |

adsb.lol autorise 500 appels par jour, soit **environ 80 minutes de direct**. Couper le direct dès qu'il ne sert plus :

```
docker compose stop avions planning
```

Tout arrêter sans perdre les données :

```
docker compose --profile direct down
```

## Faire la démonstration

Les commandes de cette partie sont à lancer dans PowerShell, Git Bash ou Linux.

**Changer une porte.** La première ligne ouvre MySQL, la deuxième se tape dedans (`exit` pour sortir). Le changement apparaît dans Kafka UI, topic `cdc.aeroport.affectations` :

```
docker compose exec mysql sh -c 'mysql -udebezium -p$MYSQL_PASSWORD aeroport'
UPDATE affectations SET porte = 'F31' WHERE vol = 'AFR23M';
```

**Calculer Gold** sans attendre l'heure suivante :

```
docker compose exec airflow airflow dags trigger flighteta
```

**Droit à l'effacement.** Supprimer l'agent et ses affectations dans MySQL, attendre une minute, puis (ici pour l'agent 3) :

```
docker compose exec spark /opt/spark/bin/spark-submit /app/rgpd.py 3
```

## Rejouer Kafka

C'est l'intérêt de l'architecture Kappa : relire tout Kafka avec une nouvelle règle, dans un autre dossier, sans toucher à la production. Ici, on garde seulement les avions à moins de 100 km, au lieu de 190.

```
docker compose run --rm --no-deps -e LAC=/lake/rejeu -e DISTANCE_MAX=100 spark /opt/spark/bin/spark-submit /app/bronze_silver.py
```

| Positions dans Silver, lors de notre essai | Nombre |
|---|---|
| En production | 36 065 |
| Après un rejeu avec la même règle | 36 065 |
| Après un rejeu avec la nouvelle règle | 20 049 |

Le rejeu est long (15 à 45 minutes selon la charge du PC). Le lancer avant la démonstration, avec `docker compose stop spark airflow` pour libérer la mémoire. Pour refaire un rejeu, effacer d'abord le précédent :

```
docker compose run --rm --no-deps spark rm -rf /lake/rejeu
```

Kafka garde les messages 7 jours. Au-delà, il faut repartir de Bronze, qui garde 30 jours.

## Tester

**Tests rapides.** Environ une minute, sans Docker ni Internet après l'installation. Il faut Python 3.10 à 3.12 et Java 17. GitHub les lance à chaque envoi de code.

```
pip install -r requirements-dev.txt
python -m pytest
```

Ils vérifient le tri des avions, les conversions d'unités, la détection des atterrissages, et qu'un lot rejoué après une panne ne crée pas de doublon dans les prédictions.

**Test de bout en bout.** Toute la plateforme doit être lancée. Le test dure 10 à 15 minutes et utilise une cinquantaine d'appels à l'API :

```
python tests/e2e.py
```

Il suit de vrais avions et un faux agent, de la source jusqu'aux écrans. Au dernier passage noté dans le rapport, **24 vérifications sur 24** ont réussi. À la fin, le direct (`avions` et `planning`) est arrêté pour économiser les appels.

<details>
<summary><b>Ce qui est vérifié</b></summary>

1. Les six pages web répondent.
2. De vrais avions, captés après le début du test, reçoivent une prédiction.
3. Un changement de porte arrive dans Silver, un statut faux part en quarantaine, il n'y a aucun doublon, et le nom de l'agent ne sort jamais de MySQL.
4. Après l'effacement de l'agent, il n'en reste aucune ligne dans Silver, Bronze et la quarantaine.
5. Airflow termine toutes ses tâches.
6. Les écrans reçoivent des données, et le total du cube est égal au nombre d'atterrissages.
7. Le compte des écrans ne peut rien modifier, et rien n'est ouvert vers l'extérieur du PC.

</details>

## Les dossiers

| Dossier | Contenu |
|---|---|
| `ingestion/` | Avions en direct, historique, planning simulé |
| `cdc/` | Tables MySQL et configuration de Debezium |
| `spark/` | Bronze, Silver, Gold, qualité, modèle, RGPD, catalogue |
| `dags/` | Les tâches Airflow et leur ordre (un « DAG ») |
| `superset/`, `grafana/`, `site/` | Les écrans |
| `tests/` | Tests rapides et test de bout en bout |
| `docs/` | Images de ce README |
| `presentation/` | Présentation interactive et vidéo |
| `livrables/` | Rapport, diapositives et fiche de proposition |

`docker-compose.yml` décrit les 13 services. `.env.example` est le modèle du fichier de mots de passe.

## Répartition du travail

| Membre | Rôle | Dossiers |
|---|---|---|
| Othmane TOUITAT KABBAJ | Ingestion, lakehouse et qualité | `ingestion/avions.py`, `ingestion/planning.py`, `cdc/`, `spark/bronze_silver.py`, `spark/qualite.py` |
| Abderrahmane NAHHAL | Analytics et Machine Learning | `ingestion/historique.py`, `spark/regles.py`, `spark/gold.py`, `spark/entrainement.py`, `spark/prediction.py` |
| Mohammed BARRA | Orchestration, visualisation et gouvernance | `dags/`, `superset/`, `grafana/`, `site/`, `spark/controle.py`, `spark/rgpd.py`, `spark/catalogue.py`, `tests/` |

Le *lakehouse* désigne ici les tables Delta Lake : Bronze, Silver et Gold.

## Limites

- **Planning fictif.** Les portes, les agents et les affectations sont inventés. On ne peut rien conclure sur le vrai travail à CDG.
- **Heure d'atterrissage estimée**, à environ une minute près. Aucune source gratuite ne la donne.
- **Destination inconnue.** Un avion en approche peut aller à Orly ou au Bourget, et recevoir quand même une prédiction.
- **Direct limité** à environ 80 minutes par jour : l'API autorise 500 appels par jour.
- **Délai d'environ une minute** entre le ciel et l'écran. Il augmente quand Airflow calcule en même temps.
- **Six jours d'historique**, dont trois pendant les fêtes. Une tempête ou un jour très chargé pourrait surprendre le modèle.
- **Un seul PC**, donc une seule copie des données dans Kafka. Une entreprise utiliserait au moins trois serveurs.

**Pistes :** ajouter la météo et le nombre d'avions en attente, reconnaître la destination, couvrir d'autres aéroports.

## Sources et licences

| Élément | Source | Licence |
|---|---|---|
| Vols en direct et historique | [adsb.lol](https://www.adsb.lol) | [ODbL 1.0](https://opendatacommons.org/licenses/odbl/summary/) : utilisation libre si l'on cite la source |
| Fond de carte | © [OpenStreetMap](https://www.openstreetmap.org/copyright) | ODbL |
| Site 3D et modèle d'avion | [CesiumJS](https://github.com/CesiumGS/cesium) | Apache 2.0 |
| Portes, agents, affectations | Inventés pour le projet | Données fictives |
