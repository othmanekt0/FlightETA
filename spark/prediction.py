import mlflow
from pyspark.sql import SparkSession
from service import publier

spark = SparkSession.builder.getOrCreate()
mlflow.set_tracking_uri("http://mlflow:5000")
MODELE = mlflow.spark.load_model("models:/flighteta@production")


def ajouter_une_fois(table, chemin, lot_id):
    """Adds a batch to Delta. If Spark replays the same batch after a crash, Delta ignores it: no duplicates.
    The name contains the stream's identifier: a new checkpoint starts again from 0 without being ignored."""
    flux = table.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId") or "manuel"
    (table.write.format("delta").mode("append")
        .option("txnAppId", f"predictions-{flux}").option("txnVersion", lot_id).save(chemin))


def predire(lot, lot_id):
    """For each plane on approach: in how many minutes will it land, at which gate, with which agent?"""
    planning = (spark.read.format("delta").load("/lake/silver/affectations").select("vol", "porte", "agent_id")
        .join(spark.read.format("delta").load("/lake/silver/agents"), "agent_id", "left").dropDuplicates(["vol"]))
    resultat = (MODELE.transform(lot.where("cap IS NOT NULL"))
        .selectExpr("*", "CASE WHEN NOT au_sol AND altitude_m < 4000 AND montee_m_min < 0 "
                         "THEN greatest(prediction, 0) END AS minutes")
        .join(planning, "vol", "left")
        .selectExpr("hex", "vol", "type", "position_a", "lat", "lon", "cap", "altitude_m", "vitesse_kmh", "distance_km",
                    "minutes", "position_a + make_dt_interval(0, 0, 0, minutes * 60) AS atterrissage_prevu",
                    "porte", "agent_id", "role", "current_timestamp() AS publie_a").cache())
    ajouter_une_fois(resultat.where("minutes IS NOT NULL").drop("porte", "agent_id", "role", "publie_a"),
                     "/lake/gold/predictions", lot_id)
    publier(resultat, "positions")
