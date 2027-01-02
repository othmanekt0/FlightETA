# FlightETA

[![Tests](https://github.com/othmanekt0/FlightETA/actions/workflows/tests.yml/badge.svg)](https://github.com/othmanekt0/FlightETA/actions/workflows/tests.yml)
![Spark 4](https://img.shields.io/badge/Spark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Kafka 4](https://img.shields.io/badge/Kafka-4.3-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-4.0-00ADD4)
![Airflow 3](https://img.shields.io/badge/Airflow-3.1-017CEE?logo=apacheairflow&logoColor=white)

**Predicts live how many minutes remain before each plane lands at Paris-CDG, so the ground crew is ready at the right time.**

On two days of flights it had never seen, the model is off by **1.02 minutes** on average. The simple calculation, distance ÷ speed, is off by **4.90 minutes**.

![Planes approaching Paris-CDG on the 3D site, with the minutes remaining](docs/demo.gif)

*The 3D site, replayed 10 times faster. The planes are real. The gates and agents are fictional. Flights: adsb.lol (ODbL). Map: © OpenStreetMap. Recorded before the interface was translated from French.*

Student project for the course *Decision Processes in Big Data*, by Othmane TOUITAT KABBAJ, Abderrahmane NAHHAL and Mohammed BARRA. Teacher: Fadwa FATHI.

## Contents

- [In short](#in-short)
- [The problem and the decision](#the-problem-and-the-decision)
- [Architecture](#architecture)
- [Follow a real flight, step by step](#follow-a-real-flight-step-by-step)
- [Bronze, Silver and Gold](#bronze-silver-and-gold)
- [Technologies](#technologies)
- [The model and its results](#the-model-and-its-results)
- [Data quality](#data-quality)
- [GDPR and security](#gdpr-and-security)
- [The screens](#the-screens)
- [Video and presentation](#video-and-presentation)
- [Install](#install)
- [Run](#run)
- [Give the demo](#give-the-demo)
- [Replay Kafka](#replay-kafka)
- [Test](#test)
- [Folders](#folders)
- [Who did what](#who-did-what)
- [Limits](#limits)
- [Sources and licences](#sources-and-licences)

## In short

1. About every 10 seconds, a program asks for the position of the planes around Paris.
2. Each position is checked, cleaned and stored.
3. A model trained on past flights predicts the minutes before landing.
4. The prediction is linked to a gate and an agent through the flight number.
5. Three screens show the result.

| In figures | |
|---|---|
| Flights studied to build and test the model | 3,330 landings over 6 days |
| Average error on 2 days never seen | 1.02 min, against 4.90 for the simple calculation |
| Delay between the sky and the screen | About one minute |
| End-to-end test | 24 checks passed out of 24 |
| Hardware | A single PC, with 8 GB of memory for Docker |

**Before you read on:** the plane positions are real. The gates, agents and assignments are **fictional**, because an airport's real schedule is confidential. The "actual" landing time is itself **estimated**, to within about a minute.

The code names its tables, fields and files in French. The main ones: `avions` = planes, `vol` = flight, `porte` = gate, `affectation` = assignment, `atterrissage` = landing, `planning` = schedule.

## The problem and the decision

Baggage handlers, ramp agents and the welcome team must be ready when the plane arrives.

- **Too early**, they wait for nothing while another flight needs them.
- **Too late**, the passengers wait and the plane leaves behind schedule.

The published time is not enough. A plane can slow down, wait its turn or take a detour to line up with the runway.

| | |
|---|---|
| **Question** | In how many minutes will this plane land? |
| **Decision it helps** | Which team to send, to which gate, and in what order? |
| **Answer** | "AFR78UC lands in 12 minutes, agent 1, gate E24." |

## Architecture

![Architecture diagram, from the sources to the screens](docs/architecture.png)

There are two sources. One says **when** the plane arrives, the other says **who** takes care of it. They meet in Kafka, then Spark joins them through the flight number.

The project combines two ideas:

- **The Kappa architecture**: all live data follows a single path, with a single cleaning code. If a rule changes, the messages kept in Kafka are read again. The alternative, called Lambda, needs two codes: one for live data and one for history.
- **The medallion architecture**: the data is stored in three layers, from the rawest to the most useful. These are Bronze, Silver and Gold.

One exception: the 6 days used for training are read from files, not from Kafka. They go through the same privacy filter and the same unit conversions.

## Follow a real flight, step by step

Here is the real journey of flight **AFR78UC**, an Air France Airbus A320, on 28 December 2026. Times are in UTC. Only the gate and the agent are fictional. In the code extracts, `...` replaces a part that was cut.

| Time | What happens |
|---|---|
| 12:05:43 | The simulator gives the flight gate E22 and agent 1, then changes the gate to E24 |
| 12:05:44 | Debezium sends both changes to Kafka |
| 12:06:02 | The plane is seen 67.4 km from CDG |
| Just after | The model predicts **12.6 minutes** |
| 12:18:31 | Landing detected, **12.5 minutes** after that position |

### 1. Ask where the planes are

`avions.py` queries the adsb.lol API, a free online service. It keeps the airliners less than 185 km from CDG and discards private and military aircraft.

```python
# ingestion/avions.py
avions = [a for a in reponse.json()["ac"] if vol_de_ligne(a)]
```

For our flight, the API answers, among other things:

```json
{ "hex": "392af2", "flight": "AFR78UC ", "t": "A320", "alt_baro": 9700, "gs": 261.2, "baro_rate": -1088, "dst": 36.386 }
```

### 2. Send the position to Kafka

Kafka is a letterbox that keeps messages in order. The program adds the source and the time, then sends the message.

```python
# ingestion/avions.py
message = {"source": "adsb.lol", "recu_a": datetime.now(timezone.utc).isoformat(), "avion": a}
kafka.produce("avions.positions", key=a["hex"], value=json.dumps(message))
```

The key, `hex`, identifies the plane. Thanks to it, the positions of one plane stay in order. Here, the message goes into partition 0 (one section of the letterbox), with number 6230.

### 3. Follow the schedule

`planning.py` plays the part of the airport employee. When a plane descends, it assigns a random gate and agent in a MySQL database. One time in ten, it then draws a new gate.

```python
# ingestion/planning.py
sql.execute("INSERT INTO affectations (vol, porte, agent_id, statut) VALUES (%s, %s, %s, 'PREVUE')",
            (vol, random.choice(PORTES), random.randint(1, 3)))
if random.random() < 0.1:  # sometimes the gate changes
```

Debezium reads the MySQL log and sends each change to Kafka, with the state before and after. This method is called CDC (*Change Data Capture*).

```json
{ "op": "u",
  "before": { "affectation_id": 167, "vol": "AFR78UC", "porte": "E22", "agent_id": 1, "statut": "PREVUE" },
  "after":  { "affectation_id": 167, "vol": "AFR78UC", "porte": "E24", "agent_id": 1, "statut": "PREVUE" } }
```

`"op": "u"` means *update*.

### 4. Copy everything to Bronze

Spark reads Kafka and copies each message without changing it. If the cleaning contains a mistake, we can start again from this copy.

```python
# spark/bronze_silver.py
.selectExpr("topic", "CAST(value AS STRING) AS valeur", "partition", "offset", "current_timestamp() AS ingere_a")
```

### 5. Check and clean for Silver

Spark opens the message and converts the units. Great Expectations then checks each row, and Spark removes the duplicates.

```python
# spark/bronze_silver.py
"try_cast(replace(alt_baro, 'ground', '0') AS DOUBLE) * 0.3048 AS altitude_m",
"gs * 1.852 AS vitesse_kmh", "baro_rate * 0.3048 AS montee_m_min", "dst * 1.852 AS distance_km"))
```

| Received | In Silver |
|---|---|
| 9,700 feet | 2,957 m |
| 261.2 knots | 484 km/h |
| 36.386 nautical miles | 67.4 km |

A position is **added** to the previous ones, because we want the whole path. An assignment **replaces** the old one, because only the current gate matters: E24 replaces E22.

```python
# spark/bronze_silver.py
.whenMatchedDelete("n.op = 'd'").whenMatchedUpdateAll()
.whenNotMatchedInsertAll("n.op <> 'd'").execute())
```

### 6. Predict

Each new position goes through the model. Spark then adds the gate and the agent.

```python
# spark/prediction.py
MODELE = mlflow.spark.load_model("models:/flighteta@production")
...
.join(planning, "vol", "left")
```

A prediction is only shown if the plane is below 4,000 m and descending.

| Time | Distance | Predicted | Observed | Simple calculation |
|---|---|---|---|---|
| 12:06:02 | 67.4 km | **12.6 min** | 12.5 min | 8.4 min |
| 12:08:29 | 53.4 km | **11.1 min** | 10.0 min | 7.0 min |
| 12:12:31 | 32.4 km | **6.0 min** | 6.0 min | 5.0 min |
| 12:16:45 | 8.9 km | **1.8 min** | 1.8 min | 2.1 min |

With the simple calculation, the team would have arrived about four minutes too early.

### 7. Detect the landing and count in Gold

No message says "the plane has landed". We deduce it: the plane is low, close, lined up with the runways and descending. Then it is not seen in flight for 30 minutes.

```sql
-- spark/regles.py
WHERE altitude_m < 600 AND distance_km < 12 AND montee_m_min < 0 AND abs(cap % 180 - 85) < 10
  AND (suivante IS NULL OR suivante > position_a + INTERVAL 30 MINUTES)
```

Gold then computes a **cube**: the number of landings per hour, per airline and per aircraft type, with every total.

```sql
-- spark/gold.py
GROUP BY CUBE (date_trunc('hour', atterri_a), compagnie, type)
```

### 8. Display

The results are copied into a small MySQL database, called the serving database. Superset, Grafana and the 3D site read it, but cannot change it.

## Bronze, Silver and Gold

| Layer | Contents | Why |
|---|---|---|
| **Bronze** | The raw messages, with their origin and arrival time | To recompute everything if there is a mistake |
| **Silver** | Positions, agents and assignments: checked rows, right units, no duplicates | A clean base for the model and the calculations |
| **Gold** | Landings, predictions, approaches, cube, evaluation | Tables ready to read |
| **Quarantine** (kept apart) | The refused rows, with the rule they broke | To understand the error without blocking the other rows |

<details>
<summary><b>The 10 tables in detail</b></summary>

| Table | Contents | Comes from | Kept for |
|---|---|---|---|
| `bronze` | Raw messages, as received | Kafka | 30 days |
| `quarantaine` | Refused rows, with the rule | `bronze` | 30 days |
| `silver/positions` | Clean positions, no duplicates | `bronze` | 30 days |
| `silver/agents` | Number and job of the agents, no name or contact details | `bronze` | Until erased |
| `silver/affectations` | Current state of the schedule | `bronze` | Until erased |
| `gold/predictions` | Predicted minutes before landing | `silver/positions` and model | 30 days |
| `gold/atterrissages` | Detected landings | `silver/positions` | Recomputed |
| `gold/approches` | Planes on approach, with gate and agent | Predictions and schedule | Recomputed |
| `gold/cube_atterrissages` | Landings per hour, airline and type | `gold/atterrissages` | Recomputed |
| `gold/evaluation` | Prediction compared with the landing | Predictions and landings | Recomputed |

The same catalogue, with every column explained, can be browsed on the 3D site.

</details>

## Technologies

| Tool | Its role here | What it brings |
|---|---|---|
| **Docker Compose** | Starts the 13 services with one command | The same installation on every PC |
| **Kafka** | Receives the messages and keeps them for 7 days | If Spark stops, the messages wait. Everything can also be read again |
| **Debezium** | Sends each MySQL change to Kafka | Sees everything, even deletions, without querying the tables |
| **Spark** | Copies, cleans, trains and predicts | One tool for live data and history. Can grow to several machines |
| **Delta Lake** | Stores Bronze, Silver and Gold | Rows can be changed and deleted safely |
| **Great Expectations** | Checks the rows entering Silver | Readable rules, and the list of wrong rows |
| **MLlib** | Trains the model | Spark's own machine learning library, so nothing to add |
| **MLflow** | Records each training and keeps the models | We always know which model is in use |
| **Airflow** | Runs the calculations every hour, in order | A failure stops what follows and stays visible |
| **MySQL** | Holds the fictional schedule and the serving database | A realistic source, and fast screens |
| **Superset** | Business dashboard | Helps to decide |
| **Grafana** | Live monitoring | Shows at once if the stream stops |
| **CesiumJS** | Shows the planes in 3D in the browser | Makes the result easy to understand |

<details>
<summary><b>What Airflow does every hour</b></summary>

```python
# dags/flighteta.py
ingestion >> gold >> controle >> conservation >> modele
```

1. **Check the ingestion**: is Debezium working?
2. **Compute Gold**, the catalogue and the serving database.
3. **Check Gold**: is the cube total equal to the number of landings? Is the model's error below 3 minutes?
4. **Apply the GDPR**: erase data older than 30 days.
5. **Retrain the model**: only on Sundays at 3 am (UTC), or on demand.

A task that fails is retried once. If it fails again, the next ones do not start.

Bronze, Silver and the prediction do not depend on Airflow: they run continuously in Spark.

</details>

## The model and its results

**What it learns.** An example is a plane position and its answer: the number of minutes before landing. The model learns from 4 days (104,053 examples). It is tested on 2 other days it has never seen (54,296 examples).

**What it looks at.** Eight pieces of information: distance, altitude, speed, climb or descent, position east and north of CDG, and the plane's heading (as two values).

**How it works.** It chains 40 small decision trees. Each tree corrects the errors of the previous ones. This method is called *Gradient-Boosted Trees*.

```python
# spark/entrainement.py
modele = GBTRegressor(featuresCol="x", labelCol="minutes", predictionCol="prediction", maxIter=40, seed=42)
```

### Results

| Average error | Distance ÷ speed | Our model |
|---|---|---|
| **2 test days never seen** | 4.90 min | **1.02 min** |
| Same days, last 10 minutes of flight | 1.08 min | **0.33 min** |
| Live (56 flights, 1,650 predictions) | 2.27 min | **0.51 min** |

**The figure to remember is 1.02 minutes.** It covers more than a thousand flights and both landing directions. The live figure is lower mostly because the planes followed were already close.

The simple calculation assumes a straight line at constant speed. The model has learned that the plane slows down and goes around the airport to line up with the runway.

<details>
<summary><b>The 6 days, the choice of settings and how reliable the reference is</b></summary>

Planes land facing the wind. Depending on the wind, they land towards the east or the west, and the path changes completely. So we took three days in each direction.

| Day (2026) | Direction | Landings | Role |
|---|---|---|---|
| 4 November | Eastward | 590 | Training |
| 12 November | Eastward | 601 | Training |
| 25 November | Eastward | 547 | Test |
| 25 December | Westward | 484 | Training |
| 26 December | Westward | 545 | Training |
| 27 December | Westward | 563 | Test |

**Settings.** The depth of the trees (5 or 7) is chosen by splitting the training days into three parts. The value 7 was kept. All the positions of one flight stay in the same part, so the model is never evaluated on a flight it already knows.

**Going to production.** A new model replaces the old one only if its error is lower or equal.

**Reliability of the reference.** The landing time is computed from the last known distance and speed. It was compared with 356 planes detected while rolling on the runway: the gap ranges from −25 to +64 seconds. The model cannot be more precise than this reference.

</details>

## Data quality

Nine rules are applied to the rows entering Silver:

| Data | Rules |
|---|---|
| Planes | Latitude, altitude, speed and distance required (4 rules) |
| Planes | Altitude between −500 and 15,000 m, speed between 0 and 1,300 km/h, distance between 0 and 190 km (3 rules) |
| Schedule | Gate required, and status among `PREVUE` (planned), `EN_COURS` (in progress), `TERMINEE` (finished) (2 rules) |

```python
# spark/qualite.py
gxe.ExpectColumnValuesToBeBetween(column="altitude_m", min_value=-500, max_value=15000),
```

A wrong row goes to quarantine, with the rule it broke. The other rows carry on: one badly received plane does not block the hundred others.

These checks revealed a mistake in our own code: a missing altitude became 0, as if the plane were on the ground. We fixed it, then recomputed Silver from Bronze.

## GDPR and security

The GDPR is the European law that protects personal data. The agents are fictional, but they are treated as real people.

| Risk | Protection |
|---|---|
| A private plane reveals a person's movements | Private and military aircraft discarded before Kafka |
| Name, email and phone number of the agents | Excluded by Debezium: they never leave MySQL |
| Data kept too long | 30 days in the position and message tables, 7 days in Kafka |
| An agent asks to be erased | Deletion in MySQL, then one command for the rest |

Erasure is not instant everywhere. The agent's **number**, without the name, stays about 7 days in Kafka and in the old versions of the files. A replay started during that time brings those rows back: the erasure then has to be run again.

**Security:**

- Every web page is reachable from this PC only (address `127.0.0.1`).
- The passwords are in a `.env` file, which is never sent to Git.
- The screens use a read-only account that cannot see the agents table.

A real production setup would also need encrypted traffic, personal accounts on Airflow, Grafana and MLflow, and a read-only Debezium account.

## The screens

These captures were taken before the interface was translated from French.

### Superset, to decide

The busy hours, the airlines, the model's error, and above all the flights on approach without a team.

![Business dashboard in Superset](presentation/superset.jpg)

### Grafana, to monitor

The state of the stream, updated every 10 seconds. The first indicator turns red if the stream stops.

![Live monitoring in Grafana](presentation/grafana.jpg)

### The 3D site, to see

The real planes, with their remaining minutes, gate and agent. Click a plane to follow it. The live view runs 2 minutes 30 behind, the time needed for the calculation. The replay button plays the last recording at ×10, even when the live stream is off.

![Planes on approach on the 3D site](presentation/site.jpg)

## Video and presentation

Both follow flight AFR78UC, with the code of each step, in French. GitHub does not run HTML pages, so **download the project** first (green **Code** button, then **Download ZIP**, or `git clone`).

- **Video** (under 7 minutes): [`presentation/FlightETA_video.mp4`](presentation/FlightETA_video.mp4). To get the video only, click the link then the download button.
- **Interactive presentation**: open [`presentation/index.html`](presentation/index.html) in a browser, from the downloaded folder. Use the arrow keys to move forward. Keep the whole `presentation/` folder, because the page uses its other files.

Going further, in French as submitted: the [report](livrables/Rapport_FlightETA.pdf), the [slides](livrables/Soutenance_FlightETA.pdf) and the [proposal](livrables/Fiche_Proposition_FlightETA.pdf).

## Install

Only once.

**You need** Docker Desktop with 8 GB of memory, and about 40 GB free on disk. Python 3 is only needed for the test.

**1.** Download the project and open a terminal in its folder.

**2.** Copy `.env.example` to `.env` and choose the passwords in it.

**3.** Download the history and train the model. The 6 days are about 20 GB to download; only 120 MB are kept.

> These commands are written for PowerShell, Git Bash or Linux, not for the `cmd` prompt.

```
docker compose up -d --build mlflow
docker compose run --rm --no-deps avions sh -c 'for j in 2026.11.04 2026.11.12 2026.11.25 2026.12.25 2026.12.26 2026.12.27; do python historique.py $j; done'
docker compose run --rm spark /opt/spark/bin/spark-submit /app/entrainement.py
```

## Run

```
docker compose --profile direct up -d --build
```

Wait about 3 minutes. The Superset dashboard appears after the first Gold calculation.

| Page | Address |
|---|---|
| 3D site and data catalogue | http://localhost:8095 |
| Superset (account `admin`, password in `.env`) | http://localhost:8093 |
| Grafana | http://localhost:8094 |
| Airflow | http://localhost:8092 |
| MLflow | http://localhost:8091 |
| Kafka UI (to see the messages) | http://localhost:8090 |

adsb.lol allows 500 calls a day, which is **about 80 minutes live**. Stop the live stream as soon as you no longer need it:

```
docker compose stop avions planning
```

Stop everything without losing data:

```
docker compose --profile direct down
```

## Give the demo

Run the commands in this section in PowerShell, Git Bash or Linux.

**Change a gate.** The first line opens MySQL, the second is typed inside it (`exit` to leave). The change appears in Kafka UI, topic `cdc.aeroport.affectations`:

```
docker compose exec mysql sh -c 'mysql -udebezium -p$MYSQL_PASSWORD aeroport'
UPDATE affectations SET porte = 'F31' WHERE vol = 'AFR23M';
```

**Compute Gold** without waiting for the next hour:

```
docker compose exec airflow airflow dags trigger flighteta
```

**Right to erasure.** Delete the agent and their assignments in MySQL, wait one minute, then (here for agent 3):

```
docker compose exec spark /opt/spark/bin/spark-submit /app/rgpd.py 3
```

## Replay Kafka

This is the point of the Kappa architecture: read all of Kafka again with a new rule, in another folder, without touching production. Here, we keep only the planes less than 100 km away, instead of 190.

```
docker compose run --rm --no-deps -e LAC=/lake/rejeu -e DISTANCE_MAX=100 spark /opt/spark/bin/spark-submit /app/bronze_silver.py
```

| Positions in Silver, in our test | Number |
|---|---|
| In production | 36,065 |
| After a replay with the same rule | 36,065 |
| After a replay with the new rule | 20,049 |

The replay is long (15 to 45 minutes depending on how busy the PC is). Run it before the demo, with `docker compose stop spark airflow` to free the memory. To replay again, erase the previous one first:

```
docker compose run --rm --no-deps spark rm -rf /lake/rejeu
```

Kafka keeps the messages for 7 days. Beyond that, start again from Bronze, which keeps 30 days.

## Test

**Quick tests.** About one minute, without Docker, and without Internet once installed. You need Python 3.10 to 3.12 and Java 17. GitHub runs them on every push.

```
pip install -r requirements-dev.txt
python -m pytest
```

They check the sorting of planes, the unit conversions, the detection of landings, and that a batch replayed after a crash creates no duplicate predictions.

**End-to-end test.** The whole platform must be running. The test takes 10 to 15 minutes and uses about fifty API calls:

```
python tests/e2e.py
```

It follows real planes and a fake agent, from the source to the screens. In the last run recorded in the report, **24 checks out of 24** passed. At the end, the live stream (`avions` and `planning`) is stopped to save calls.

<details>
<summary><b>What is checked</b></summary>

1. The six web pages answer.
2. Real planes, detected after the test started, receive a prediction.
3. A gate change reaches Silver, a wrong status goes to quarantine, there are no duplicates, and the agent's name never leaves MySQL.
4. After the agent is erased, no row about them remains in Silver, Bronze or the quarantine.
5. Airflow finishes all its tasks.
6. The screens receive data, and the cube total equals the number of landings.
7. The screens' account cannot change anything, and nothing is open to the outside of the PC.

</details>

## Folders

| Folder | Contents |
|---|---|
| `ingestion/` | Live planes, history, simulated schedule |
| `cdc/` | MySQL tables and Debezium configuration |
| `spark/` | Bronze, Silver, Gold, quality, model, GDPR, catalogue |
| `dags/` | The Airflow tasks and their order (a "DAG") |
| `superset/`, `grafana/`, `site/` | The screens |
| `tests/` | Quick tests and end-to-end test |
| `docs/` | Images of this README |
| `presentation/` | Interactive presentation and video |
| `livrables/` | Report, slides and proposal |

`docker-compose.yml` describes the 13 services. `.env.example` is the template for the password file.

## Who did what

| Member | Role | Folders |
|---|---|---|
| Othmane TOUITAT KABBAJ | Ingestion, lakehouse and quality | `ingestion/avions.py`, `ingestion/planning.py`, `cdc/`, `spark/bronze_silver.py`, `spark/qualite.py` |
| Abderrahmane NAHHAL | Analytics and machine learning | `ingestion/historique.py`, `spark/regles.py`, `spark/gold.py`, `spark/entrainement.py`, `spark/prediction.py` |
| Mohammed BARRA | Orchestration, visualisation and governance | `dags/`, `superset/`, `grafana/`, `site/`, `spark/controle.py`, `spark/rgpd.py`, `spark/catalogue.py`, `tests/` |

The *lakehouse* here means the Delta Lake tables: Bronze, Silver and Gold.

## Limits

- **Fictional schedule.** The gates, agents and assignments are invented. Nothing can be concluded about the real work at CDG.
- **Estimated landing time**, to within about a minute. No free source provides it.
- **Unknown destination.** A plane on approach may be going to Orly or Le Bourget, and still receive a prediction.
- **Live time limited** to about 80 minutes a day: the API allows 500 calls a day.
- **A delay of about one minute** between the sky and the screen. It grows when Airflow is computing at the same time.
- **Six days of history**, three of them during the holidays. A storm or a very busy day could surprise the model.
- **A single PC**, so a single copy of the data in Kafka. A company would use at least three servers.

**Ideas:** add the weather and the number of planes waiting, recognise the destination, cover other airports.

## Sources and licences

| Item | Source | Licence |
|---|---|---|
| Live and past flights | [adsb.lol](https://www.adsb.lol) | [ODbL 1.0](https://opendatacommons.org/licenses/odbl/summary/): free to use if the source is credited |
| Base map | © [OpenStreetMap](https://www.openstreetmap.org/copyright) | ODbL |
| 3D site and plane model | [CesiumJS](https://github.com/CesiumGS/cesium) | Apache 2.0 |
| Gates, agents, assignments | Invented for the project | Fictional data |
