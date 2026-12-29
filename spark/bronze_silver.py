import os
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from qualite import REGLES, controler

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
LAC = os.environ.get("LAC", "/lake")
REJEU = LAC != "/lake"  # rejeu Kappa : on relit tout Kafka dans un autre dossier, sans toucher à la production

TABLES = {
    "bronze": "topic STRING, valeur STRING, partition INT, offset BIGINT, ingere_a TIMESTAMP",
    "silver/positions": "hex STRING, vol STRING, type STRING, position_a TIMESTAMP, lat DOUBLE, lon DOUBLE, au_sol BOOLEAN, "
                        "altitude_m DOUBLE, vitesse_kmh DOUBLE, montee_m_min DOUBLE, cap DOUBLE, distance_km DOUBLE",
    "silver/agents": "agent_id INT, role STRING",
    "silver/affectations": "affectation_id INT, vol STRING, porte STRING, agent_id INT, statut STRING",
    "quarantaine": "topic STRING, regle STRING, partition INT, offset BIGINT, valeur STRING",
}
for nom, colonnes in TABLES.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{LAC}/{nom}` ({colonnes}) USING delta")

AVION = "recu_a TIMESTAMP, avion STRUCT<hex STRING, flight STRING, t STRING, lat DOUBLE, lon DOUBLE, " \
        "alt_baro STRING, gs DOUBLE, baro_rate DOUBLE, track DOUBLE, dst DOUBLE, seen_pos DOUBLE>"


def valides(lignes, lot, topic):
    """Garde les lignes correctes et envoie les autres en quarantaine, avec la règle non respectée."""
    lignes = lignes.cache()
    rejets = [] if lignes.isEmpty() else controler(lignes, topic)
    if not rejets:
        return lignes
    rejets = spark.createDataFrame(rejets, "regle STRING, partition INT, offset BIGINT")
    (DeltaTable.forPath(spark, f"{LAC}/quarantaine").alias("q")
        .merge(rejets.join(lot.where(F.col("topic") == topic), ["partition", "offset"]).alias("n"),
               "q.topic = n.topic AND q.partition = n.partition AND q.offset = n.offset AND q.regle = n.regle")
        .whenNotMatchedInsertAll().execute())
    return lignes.join(rejets, ["partition", "offset"], "left_anti")


def vers_silver(lot, _):
    lot = lot.cache()
    # Avions : unités converties, doublons enlevés
    positions = (lot.where("topic = 'avions.positions'")
        .select("partition", "offset", F.from_json("valeur", AVION).alias("m"))
        .select("partition", "offset", "m.recu_a", "m.avion.*")
        .selectExpr("partition", "offset", "hex", "trim(flight) AS vol", "t AS type", "lat", "lon", "track AS cap",
                    "date_trunc('second', recu_a - make_interval(0,0,0,0,0,0,seen_pos)) AS position_a",
                    "alt_baro = 'ground' AS au_sol",
                    "try_cast(replace(alt_baro, 'ground', '0') AS DOUBLE) * 0.3048 AS altitude_m",
                    "gs * 1.852 AS vitesse_kmh", "baro_rate * 0.3048 AS montee_m_min", "dst * 1.852 AS distance_km"))
    positions = valides(positions, lot, "avions.positions").dropDuplicates(["hex", "position_a"])
    (DeltaTable.forPath(spark, f"{LAC}/silver/positions").alias("s")
        .merge(positions.alias("n"), "s.hex = n.hex AND s.position_a = n.position_a")
        .whenNotMatchedInsertAll().execute())

    # Planning : seul le dernier état de chaque ligne est gardé
    for nom, cle in (("agents", "agent_id"), ("affectations", "affectation_id")):
        ligne = f"STRUCT<{TABLES['silver/' + nom]}>"
        topic = f"cdc.aeroport.{nom}"
        lignes = (lot.where((F.col("topic") == topic) & F.col("valeur").isNotNull())
            .select("partition", "offset", F.from_json("valeur", f"op STRING, before {ligne}, after {ligne}").alias("m"))
            .select("partition", "offset", "m.op", F.expr("coalesce(m.after, m.before)").alias("l"))
            .select("partition", "offset", "op", "l.*"))
        if lignes.isEmpty():
            continue
        if topic in REGLES:
            # Une suppression n'est pas contrôlée : elle doit toujours arriver jusqu'à Silver
            lignes = valides(lignes.where("op <> 'd'"), lot, topic).unionByName(lignes.where("op = 'd'"))
        derniers = (lignes.groupBy(cle).agg(F.max_by(F.struct(*lignes.columns), "offset").alias("d"))
            .select("d.*"))
        (DeltaTable.forPath(spark, f"{LAC}/silver/{nom}").alias("s")
            .merge(derniers.alias("n"), f"s.{cle} = n.{cle}")
            .whenMatchedDelete("n.op = 'd'").whenMatchedUpdateAll()
            .whenNotMatchedInsertAll("n.op <> 'd'").execute())
    spark.catalog.clearCache()  # libère la mémoire à la fin de chaque lot


def lancer(flux, nom):
    """Démarre un flux : en continu, ou pour un rejeu, jusqu'à la fin de ce qui existe déjà."""
    flux = flux.option("checkpointLocation", f"{LAC}/_checkpoints/{nom}")
    if REJEU:
        flux.trigger(availableNow=True).start().awaitTermination()
    else:
        flux.trigger(processingTime="10 seconds").start()


def lire(table):
    return spark.readStream.format("delta").option("skipChangeCommits", "true").load(f"{LAC}/{table}").writeStream


# BRONZE : copie brute de Kafka
lancer(spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "avions.positions,cdc.aeroport.agents,cdc.aeroport.affectations")
    .option("startingOffsets", "earliest").load()
    .selectExpr("topic", "CAST(value AS STRING) AS valeur", "partition", "offset", "current_timestamp() AS ingere_a")
    .coalesce(1)  # un seul fichier par lot
    .writeStream.format("delta").option("path", f"{LAC}/bronze"), "bronze")

# SILVER : données propres
lancer(lire("bronze").foreachBatch(vers_silver), "silver")

if REJEU:
    for nom in TABLES:
        avant, apres = (spark.read.format("delta").load(f"{lac}/{nom}").count() for lac in ("/lake", LAC))
        print(f"{nom} : {avant} lignes en production, {apres} après le rejeu")
else:
    # PRÉDICTION : chaque nouvelle position propre passe dans le modèle
    from prediction import predire
    lancer(lire("silver/positions").foreachBatch(predire), "predictions")
    spark.streams.awaitAnyTermination()
