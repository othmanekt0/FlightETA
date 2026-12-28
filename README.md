# FlightETA

**Prédire en direct dans combien de minutes les avions vont atterrir à Paris-CDG.**

Projet Processus Décisionnel en Big Data, par Othmane TOUITAT KABBAJ, Abderrahmane NAHHAL et Mohammed BARRA.

## Lancer le projet

Prérequis : Docker Desktop démarré. La première fois, copier `.env.example` en `.env` et y choisir un mot de passe.

```
docker compose up -d
```

| Service | Adresse |
|---|---|
| Kafka UI | http://localhost:8090 |
| Kafka (entre conteneurs) | `kafka:9092` |

### Avions en direct

```
docker compose up -d --build avions
docker compose logs -f avions
docker compose stop avions
```

Une requête toutes les 10 secondes. adsb.lol autorise 500 requêtes par jour sans clé, soit environ 80 minutes de direct : à lancer seulement quand on en a besoin.

Données : [adsb.lol](https://www.adsb.lol), licence [ODbL 1.0](https://opendatacommons.org/licenses/odbl/summary/). Les avions privés et militaires sont écartés avant stockage.

### Base de l'aéroport (CDC)

Agents et affectations **fictifs**. Chaque changement arrive dans Kafka (`cdc.aeroport.*`) grâce à Debezium. Le nom, l'email et le téléphone des agents ne quittent jamais MySQL.

Ouvrir la base :

```
docker compose exec mysql sh -c 'mysql -udebezium -p$MYSQL_PASSWORD aeroport'
```

### Planning simulé

`docker compose up -d planning` donne une porte et un agent fictifs à chaque avion en approche.

### Bronze et Silver (Spark, Delta Lake)

```
docker compose up -d --build spark
docker compose stop spark
```

Bronze est la copie brute de Kafka, Silver contient les données propres. Les tables sont dans le volume Docker `lake`.

Avant Silver, Great Expectations contrôle chaque ligne (règles dans `spark/qualite.py`). Les lignes fausses vont dans la table `quarantaine`, avec la règle non respectée.

### Gold

```
docker compose run --rm spark /opt/spark/bin/spark-submit /app/gold.py
```

Calcule les tables Gold : `atterrissages`, `approches` (avions + planning) et `cube_atterrissages`.

Arrêter sans perdre les données : `docker compose down`

## Avancement

- [x] 1. Base du projet et Kafka
- [x] 2. Avions en direct
- [x] 3. CDC avec MySQL et Debezium
- [x] 4. Bronze et Silver (Delta Lake)
- [x] 5. Qualité (Great Expectations)
- [x] 6. Gold, cube Spark SQL et rejeu
- [ ] 7. Machine Learning (MLlib, MLflow)
- [ ] 8. Orchestration (Airflow)
- [ ] 9. Visualisation (Superset, Grafana, site 3D)
- [ ] 10. RGPD et livrables
- [ ] 11. Présentation interactive animée et vidéo : le parcours d'un événement, étape par étape
