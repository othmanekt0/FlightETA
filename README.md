# FlightETA

**Prédire en direct dans combien de minutes les avions vont atterrir à Paris-CDG.**

Sur deux jours de vols jamais vus, le modèle se trompe en moyenne de **1,02 minute**, contre 4,90 pour le calcul simple « distance ÷ vitesse ».

![Le site 3D](presentation/site.jpg)

Projet Processus Décisionnel en Big Data, par Othmane TOUITAT KABBAJ, Abderrahmane NAHHAL et Mohammed BARRA.

## Comment ça marche

![Architecture](docs/architecture.png)

1. `avions.py` demande les avions autour de CDG et les envoie dans **Kafka**. **Debezium** y envoie aussi chaque changement du planning (portes et agents, **fictifs**).
2. **Spark** copie tout dans **Bronze**, contrôle les lignes avec **Great Expectations**, et les nettoie dans **Silver** (Delta Lake).
3. Un modèle **MLlib**, suivi par **MLflow**, prédit les minutes avant l'atterrissage.
4. **Airflow** calcule **Gold** (atterrissages, cube, évaluation) chaque heure, le contrôle et applique le RGPD.
5. **Superset**, **Grafana** et un site **3D** affichent le résultat.

Pour tout comprendre en suivant un vrai vol : ouvrir `presentation/index.html` dans un navigateur (flèches du clavier pour avancer), ou regarder `presentation/FlightETA_video.mp4`.

## Installer (une seule fois)

Prérequis : Docker Desktop avec 8 Go de mémoire, et environ 40 Go libres sur le disque.

1. Copier `.env.example` en `.env` et y choisir les mots de passe.
2. Télécharger l'historique et entraîner le modèle. Les 6 jours représentent environ 20 Go à télécharger ; seuls 120 Mo sont gardés.

```
docker compose up -d --build mlflow
docker compose run --rm --no-deps avions sh -c "for j in 2026.11.04 2026.11.12 2026.11.25 2026.12.25 2026.12.26 2026.12.27; do python historique.py $j; done"
docker compose run --rm spark /opt/spark/bin/spark-submit /app/entrainement.py
```

Dans Git Bash ou Linux, mettre des guillemets simples à la place des doubles dans la deuxième commande.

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
| Kafka UI | http://localhost:8090 |

adsb.lol autorise 500 appels par jour, soit **environ 80 minutes de direct**. Couper le direct dès qu'il ne sert plus :

```
docker compose stop avions planning
```

Tout arrêter sans perdre les données :

```
docker compose --profile direct down
```

## Pour la démonstration

Changer une porte et la suivre dans Kafka UI (topic `cdc.aeroport.affectations`) :

```
docker compose exec mysql sh -c 'mysql -udebezium -p$MYSQL_PASSWORD aeroport'
UPDATE affectations SET porte = 'F31' WHERE vol = 'AFR23M';
```

Calculer Gold sans attendre l'heure suivante :

```
docker compose exec airflow airflow dags trigger flighteta
```

Rejeu Kappa : relire tout Kafka avec une nouvelle règle, dans un autre dossier, sans toucher à la production :

```
docker compose run --rm --no-deps -e LAC=/lake/rejeu -e DISTANCE_MAX=100 spark /opt/spark/bin/spark-submit /app/bronze_silver.py
```

Le rejeu est long (15 à 45 minutes selon la charge du PC) : le lancer avant la démonstration, avec `docker compose stop spark airflow` pour libérer la mémoire. Pour refaire un rejeu, effacer d'abord le précédent :

```
docker compose run --rm --no-deps spark rm -rf /lake/rejeu
```

Droit à l'effacement : supprimer l'agent et ses affectations dans MySQL, attendre une minute, puis (ici pour l'agent 3) :

```
docker compose exec spark /opt/spark/bin/spark-submit /app/rgpd.py 3
```

## Tester

Toute la plateforme doit être lancée. Le test dure 10 à 15 minutes et utilise une cinquantaine d'appels à l'API :

```
python tests/e2e.py
```

## Les dossiers

| Dossier | Contenu |
|---|---|
| `ingestion/` | Avions en direct, historique, planning simulé |
| `cdc/` | Tables MySQL et configuration de Debezium |
| `spark/` | Bronze, Silver, Gold, qualité, modèle, RGPD, catalogue |
| `dags/` | DAG Airflow |
| `superset/`, `grafana/`, `site/` | Les écrans |
| `presentation/` | Présentation interactive et vidéo |
| `livrables/` | Rapport, diapositives, fiche de contribution |

## Répartition

| Membre | Rôle | Dossiers |
|---|---|---|
| Othmane TOUITAT KABBAJ | Ingestion, lakehouse et qualité | `ingestion/avions.py`, `ingestion/planning.py`, `cdc/`, `spark/bronze_silver.py`, `spark/qualite.py` |
| Abderrahmane NAHHAL | Analytics et Machine Learning | `ingestion/historique.py`, `spark/regles.py`, `spark/gold.py`, `spark/entrainement.py`, `spark/prediction.py` |
| Mohammed BARRA | Orchestration, visualisation et gouvernance | `dags/`, `superset/`, `grafana/`, `site/`, `spark/controle.py`, `spark/rgpd.py`, `spark/catalogue.py`, `tests/` |

## Limites

- L'heure d'atterrissage est estimée, à environ une minute près.
- La destination est inconnue : un avion en approche peut aller à Orly.
- Le planning est fictif.

Données de vol : [adsb.lol](https://www.adsb.lol), licence [ODbL 1.0](https://opendatacommons.org/licenses/odbl/summary/). Fond de carte : © OpenStreetMap. Modèle 3D : CesiumJS (Apache 2.0).
