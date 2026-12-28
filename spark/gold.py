from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
for nom in ("positions", "agents", "affectations"):
    spark.read.format("delta").load(f"/lake/silver/{nom}").createOrReplaceTempView(nom)


def gold(nom, requete):
    table = spark.sql(requete)
    table.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"/lake/gold/{nom}")
    spark.read.format("delta").load(f"/lake/gold/{nom}").createOrReplaceTempView(nom)


# 1. Atterrissages : l'avion est bas, près de CDG, il descend dans l'axe des pistes (85° ou 265°)...
#    et on ne le revoit plus en vol pendant 30 minutes
gold("atterrissages", """
    WITH en_vol AS (
        SELECT *, lead(position_a) OVER (PARTITION BY hex ORDER BY position_a) AS suivante
        FROM positions WHERE NOT au_sol)
    SELECT hex, vol, left(vol, 3) AS compagnie, type, vitesse_kmh,
           position_a + make_dt_interval(0, 0, 0, greatest(distance_km - 2, 0) / vitesse_kmh * 3600) AS atterri_a
    FROM en_vol
    WHERE altitude_m < 600 AND distance_km < 12 AND montee_m_min < 0 AND abs(cap % 180 - 85) < 10
      AND (suivante IS NULL OR suivante > position_a + INTERVAL 30 MINUTES)
      AND position_a < (SELECT max(position_a) FROM positions) - INTERVAL 2 MINUTES""")

# 2. Le lien avions + planning : les vols en approche, avec leur porte et leur agent
gold("approches", """
    WITH p AS (
        SELECT *, lag(distance_km) OVER (PARTITION BY hex ORDER BY position_a) AS avant,
               row_number() OVER (PARTITION BY hex ORDER BY position_a DESC) AS rang,
               max(position_a) OVER () AS maintenant
        FROM positions)
    SELECT p.vol, p.type, p.position_a, p.distance_km, p.altitude_m, p.vitesse_kmh, a.porte, a.agent_id, g.role
    FROM p LEFT JOIN affectations a ON p.vol = a.vol LEFT JOIN agents g ON a.agent_id = g.agent_id
    WHERE rang = 1 AND position_a > maintenant - INTERVAL 1 MINUTE
      AND NOT au_sol AND altitude_m < 4000 AND montee_m_min < 0 AND distance_km < avant""")

# 3. Cube : atterrissages par heure, compagnie et type d'avion, avec tous les totaux
gold("cube_atterrissages", """
    SELECT date_trunc('hour', atterri_a) AS heure, compagnie, type,
           count(*) AS atterrissages, round(avg(vitesse_kmh)) AS vitesse_moyenne
    FROM atterrissages
    GROUP BY CUBE (date_trunc('hour', atterri_a), compagnie, type)""")
