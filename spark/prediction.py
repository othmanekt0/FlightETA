import mlflow
from pyspark.sql import SparkSession
from service import publier

spark = SparkSession.builder.getOrCreate()
mlflow.set_tracking_uri("http://mlflow:5000")
MODELE = mlflow.spark.load_model("models:/flighteta@production")


def predire(lot, _):
    """Pour chaque avion en approche : dans combien de minutes atterrit-il, à quelle porte, avec quel agent ?"""
    planning = (spark.read.format("delta").load("/lake/silver/affectations").select("vol", "porte", "agent_id")
        .join(spark.read.format("delta").load("/lake/silver/agents"), "agent_id", "left").dropDuplicates(["vol"]))
    resultat = (MODELE.transform(lot.where("cap IS NOT NULL"))
        .selectExpr("*", "CASE WHEN NOT au_sol AND altitude_m < 4000 AND montee_m_min < 0 "
                         "THEN greatest(prediction, 0) END AS minutes")
        .join(planning, "vol", "left")
        .selectExpr("hex", "vol", "type", "position_a", "lat", "lon", "cap", "altitude_m", "vitesse_kmh", "distance_km",
                    "minutes", "position_a + make_dt_interval(0, 0, 0, minutes * 60) AS atterrissage_prevu",
                    "porte", "agent_id", "role", "current_timestamp() AS publie_a").cache())
    (resultat.where("minutes IS NOT NULL").drop("porte", "agent_id", "role", "publie_a")
        .write.format("delta").mode("append").save("/lake/gold/predictions"))
    publier(resultat, "positions")
