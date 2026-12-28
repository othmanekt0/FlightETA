"""Vérifie que Gold est cohérent. Une erreur ici arrête le DAG Airflow."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
gold = {n: spark.read.format("delta").load(f"/lake/gold/{n}") for n in ("atterrissages", "cube_atterrissages", "evaluation")}

poses = gold["atterrissages"].count()
total = gold["cube_atterrissages"].where("heure IS NULL AND compagnie IS NULL AND type IS NULL").first()["atterrissages"]
erreur = gold["evaluation"].selectExpr("avg(abs(predit - reel))").first()[0]
print(f"Atterrissages : {poses}, total du cube : {total}, erreur du modèle : {erreur:.2f} min")

assert poses > 0, "Aucun atterrissage"
assert poses == total, "Le cube ne correspond pas aux atterrissages"
assert erreur < 3, "Le modèle se trompe trop : il faut le réentraîner"
