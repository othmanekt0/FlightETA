import mlflow
from pyspark.sql import SparkSession

SparkSession.builder.getOrCreate()
mlflow.set_tracking_uri("http://mlflow:5000")
MODELE = mlflow.spark.load_model("models:/flighteta/latest")  # la dernière version entraînée


def predire(lot, _):
    """Pour chaque avion en approche : dans combien de minutes va-t-il atterrir ?"""
    en_approche = lot.where("NOT au_sol AND altitude_m < 4000 AND montee_m_min < 0 AND cap IS NOT NULL")
    (MODELE.transform(en_approche)
        .selectExpr("hex", "vol", "type", "position_a", "lat", "lon", "cap", "altitude_m", "vitesse_kmh", "distance_km",
                    "greatest(prediction, 0) AS minutes",
                    "position_a + make_dt_interval(0, 0, 0, greatest(prediction, 0) * 60) AS atterrissage_prevu")
        .write.format("delta").mode("append").save("/lake/gold/predictions"))
