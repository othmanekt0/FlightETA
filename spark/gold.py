from pyspark.sql import SparkSession
from regles import ATTERRISSAGES
from service import publier
from catalogue import catalogue

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
for nom in ("positions", "agents", "affectations"):
    spark.read.format("delta").load(f"/lake/silver/{nom}").createOrReplaceTempView(nom)
spark.read.format("delta").load("/lake/gold/predictions").createOrReplaceTempView("predictions")


def gold(nom, requete):
    table = spark.sql(requete)
    table.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"/lake/gold/{nom}")
    table = spark.read.format("delta").load(f"/lake/gold/{nom}")
    table.createOrReplaceTempView(nom)
    publier(table, nom, "overwrite")


# 1. Atterrissages
gold("atterrissages", ATTERRISSAGES)

# 2. Linking planes and schedule: the last prediction of each flight, with its gate and agent
gold("approches", """
    SELECT p.vol, p.type, p.distance_km, p.altitude_m, p.minutes, p.atterrissage_prevu, a.porte, a.agent_id, g.role
    FROM (SELECT *, row_number() OVER (PARTITION BY hex ORDER BY position_a DESC) AS rang,
                 max(position_a) OVER () AS maintenant FROM predictions) p
    LEFT JOIN affectations a ON p.vol = a.vol LEFT JOIN agents g ON a.agent_id = g.agent_id
    WHERE rang = 1 AND position_a > maintenant - INTERVAL 1 MINUTE""")

# 3. Cube: landings per hour, airline and aircraft type, with every total
gold("cube_atterrissages", """
    SELECT date_trunc('hour', atterri_a) AS heure, compagnie, type,
           count(*) AS atterrissages, round(avg(vitesse_kmh)) AS vitesse_moyenne
    FROM atterrissages
    GROUP BY CUBE (date_trunc('hour', atterri_a), compagnie, type)""")

# 4. Was the model right? Each prediction is compared with the actual landing
gold("evaluation", """
    SELECT p.vol, p.position_a, p.distance_km, p.minutes AS predit,
           timestampdiff(SECOND, p.position_a, a.atterri_a) / 60 AS reel,
           p.distance_km / p.vitesse_kmh * 60 AS calcul_simple
    FROM predictions p JOIN atterrissages a
      ON p.hex = a.hex AND p.position_a BETWEEN a.atterri_a - INTERVAL 40 MINUTES AND a.atterri_a""")

# 5. Quality: how many rows were rejected, and by which rule?
quarantaine = spark.read.format("delta").load("/lake/quarantaine")
publier(quarantaine.groupBy("topic", "regle").count(), "quarantaine", "overwrite")

# 6. The catalogue: each table and each column, with its type and description
publier(catalogue(spark), "catalogue", "overwrite")
