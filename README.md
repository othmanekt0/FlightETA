# FlightETA

**Prédire en direct dans combien de minutes les avions vont atterrir à Paris-CDG.**

Projet Processus Décisionnel en Big Data, par Othmane TOUITAT KABBAJ, Abderrahmane NAHHAL et Mohammed BARRA.

## Lancer le projet

Prérequis : Docker Desktop démarré.

```
docker compose up -d
```

| Service | Adresse |
|---|---|
| Kafka UI | http://localhost:8090 |
| Kafka (depuis le PC) | `127.0.0.1:9094` |
| Kafka (depuis un conteneur) | `kafka:9092` |

Arrêter sans perdre les données : `docker compose down`

## Avancement

- [x] 1. Base du projet et Kafka
- [ ] 2. Avions en direct
- [ ] 3. CDC avec MySQL et Debezium
- [ ] 4. Bronze et Silver (Delta Lake)
- [ ] 5. Qualité (Great Expectations)
- [ ] 6. Gold, cube Spark SQL et rejeu
- [ ] 7. Machine Learning (MLlib, MLflow)
- [ ] 8. Orchestration (Airflow)
- [ ] 9. Visualisation (Superset, Grafana, site 3D)
- [ ] 10. RGPD et livrables
