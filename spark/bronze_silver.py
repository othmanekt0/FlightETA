from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

TABLES = {
    "bronze": "topic STRING, valeur STRING, partition INT, offset BIGINT, ingere_a TIMESTAMP",
    "silver/positions": "hex STRING, vol STRING, type STRING, position_a TIMESTAMP, lat DOUBLE, lon DOUBLE, au_sol BOOLEAN, "
                        "altitude_m DOUBLE, vitesse_kmh DOUBLE, montee_m_min DOUBLE, cap DOUBLE, distance_km DOUBLE",
    "silver/agents": "agent_id INT, role STRING",
    "silver/affectations": "affectation_id INT, vol STRING, porte STRING, agent_id INT, statut STRING",
}
for nom, colonnes in TABLES.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`/lake/{nom}` ({colonnes}) USING delta")

AVION = "recu_a TIMESTAMP, avion STRUCT<hex STRING, flight STRING, t STRING, lat DOUBLE, lon DOUBLE, " \
        "alt_baro STRING, gs DOUBLE, baro_rate DOUBLE, track DOUBLE, dst DOUBLE, seen_pos DOUBLE>"


def vers_silver(lot, _):
    # Avions : unités converties, doublons enlevés
    positions = (lot.where("topic = 'avions.positions'")
        .select(F.from_json("valeur", AVION).alias("m")).select("m.recu_a", "m.avion.*")
        .selectExpr("hex", "trim(flight) AS vol", "t AS type", "lat", "lon", "track AS cap",
                    "date_trunc('second', recu_a - make_interval(0,0,0,0,0,0,seen_pos)) AS position_a",
                    "alt_baro = 'ground' AS au_sol",
                    "coalesce(try_cast(alt_baro AS DOUBLE), 0) * 0.3048 AS altitude_m",
                    "gs * 1.852 AS vitesse_kmh", "baro_rate * 0.3048 AS montee_m_min", "dst * 1.852 AS distance_km")
        .dropDuplicates(["hex", "position_a"]))
    (DeltaTable.forPath(spark, "/lake/silver/positions").alias("s")
        .merge(positions.alias("n"), "s.hex = n.hex AND s.position_a = n.position_a")
        .whenNotMatchedInsertAll().execute())

    # Planning : seul le dernier état de chaque ligne est gardé
    for nom, cle in (("agents", "agent_id"), ("affectations", "affectation_id")):
        ligne = f"STRUCT<{TABLES['silver/' + nom]}>"
        derniers = (lot.where(f"topic = 'cdc.aeroport.{nom}' AND valeur IS NOT NULL")
            .select("offset", F.from_json("valeur", f"op STRING, before {ligne}, after {ligne}").alias("m"))
            .selectExpr("offset", "m.op", "coalesce(m.after, m.before) AS ligne")
            .groupBy(f"ligne.{cle}").agg(F.max_by(F.struct("op", "ligne"), "offset").alias("d"))
            .select("d.op", "d.ligne.*"))
        (DeltaTable.forPath(spark, f"/lake/silver/{nom}").alias("s")
            .merge(derniers.alias("n"), f"s.{cle} = n.{cle}")
            .whenMatchedDelete("n.op = 'd'").whenMatchedUpdateAll()
            .whenNotMatchedInsertAll("n.op <> 'd'").execute())


# BRONZE : copie brute de Kafka
(spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "avions.positions,cdc.aeroport.agents,cdc.aeroport.affectations")
    .option("startingOffsets", "earliest").load()
    .selectExpr("topic", "CAST(value AS STRING) AS valeur", "partition", "offset", "current_timestamp() AS ingere_a")
    .writeStream.option("checkpointLocation", "/lake/_checkpoints/bronze")
    .trigger(processingTime="10 seconds").format("delta").start("/lake/bronze"))

# SILVER : données propres
(spark.readStream.format("delta").load("/lake/bronze")
    .writeStream.option("checkpointLocation", "/lake/_checkpoints/silver")
    .trigger(processingTime="10 seconds").foreachBatch(vers_silver).start())

spark.streams.awaitAnyTermination()
