import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import SQLTransformer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession
from regles import ATTERRISSAGES, VARIABLES

JOURS_TEST = "'2026-11-25', '2026-12-27'"  # un jour vers l'est, un jour vers l'ouest : jamais vus par le modèle

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Les avions passés, et l'heure à laquelle ils ont atterri
(spark.read.csv("/lake/historique/*.csv.gz", schema="hex STRING, vol STRING, type STRING, position_a TIMESTAMP, "
                "lat DOUBLE, lon DOUBLE, au_sol BOOLEAN, altitude_m DOUBLE, vitesse_kmh DOUBLE, "
                "montee_m_min DOUBLE, cap DOUBLE, distance_km DOUBLE")
    .where("vitesse_kmh > 0 AND cap IS NOT NULL").createOrReplaceTempView("positions"))
spark.sql(ATTERRISSAGES).createOrReplaceTempView("atterrissages")

# 2. Un exemple = une position + la réponse : combien de minutes avant l'atterrissage ?
exemples = spark.sql("""
    SELECT p.*, a.atterri_a, timestampdiff(SECOND, position_a, atterri_a) / 60 AS minutes,
           distance_km / p.vitesse_kmh * 60 AS calcul_simple, abs(hash(p.hex, a.atterri_a)) % 3 AS groupe
    FROM positions p JOIN atterrissages a
      ON p.hex = a.hex AND position_a BETWEEN atterri_a - INTERVAL 40 MINUTES AND atterri_a
    WHERE NOT au_sol AND second(position_a) < 10""").cache()  # environ une position par minute
passe = exemples.where(f"date(atterri_a) NOT IN ({JOURS_TEST})")
test = exemples.where(f"date(atterri_a) IN ({JOURS_TEST})")

# 3. Le modèle : préparer les variables, puis des arbres de décision qui se corrigent l'un l'autre
modele = GBTRegressor(featuresCol="x", labelCol="minutes", predictionCol="prediction", maxIter=40, seed=42)
pipeline = Pipeline(stages=[
    SQLTransformer(statement="SELECT *, " + ", ".join(f"{v} AS v_{k}" for k, v in VARIABLES.items()) + " FROM __THIS__"),
    VectorAssembler(inputCols=[f"v_{k}" for k in VARIABLES], outputCol="x"),
    modele])


def erreur(donnees, colonne="prediction"):
    return RegressionEvaluator(labelCol="minutes", predictionCol=colonne, metricName="mae").evaluate(donnees)


def promouvoir(erreur_nouveau):
    """Le nouveau modèle ne remplace celui en production que s'il fait mieux, ou aussi bien."""
    client = mlflow.MlflowClient()
    nouveau = max(int(v.version) for v in client.search_model_versions("name='flighteta'"))
    try:
        actuel = client.get_model_version_by_alias("flighteta", "production")
        erreur_actuel = client.get_run(actuel.run_id).data.metrics["erreur_modele_min"]
    except mlflow.exceptions.MlflowException:
        erreur_actuel = float("inf")  # aucun modèle en production
    if erreur_nouveau <= erreur_actuel:
        client.set_registered_model_alias("flighteta", "production", nouveau)
    print(f"Nouveau : {erreur_nouveau:.2f} min, en production : {erreur_actuel:.2f} min")


# 4. Entraîner, tester sur les jours jamais vus, et tout noter dans MLflow
mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("FlightETA")
with mlflow.start_run():
    recherche = CrossValidator(estimator=pipeline, evaluator=RegressionEvaluator(labelCol="minutes", metricName="mae"),
                               estimatorParamMaps=ParamGridBuilder().addGrid(modele.maxDepth, [5, 7]).build(),
                               numFolds=3, foldCol="groupe").fit(passe)
    meilleur = recherche.bestModel
    predit = meilleur.transform(test).cache()
    mlflow.log_params({"profondeur": meilleur.stages[-1].getMaxDepth(), "arbres": 40, "jours_test": JOURS_TEST,
                       "exemples_passe": passe.count(), "exemples_test": test.count()})
    mlflow.log_metrics({"erreur_modele_min": erreur(predit), "erreur_calcul_simple_min": erreur(predit, "calcul_simple"),
                        "erreur_modele_10_dernieres_min": erreur(predit.where("minutes <= 10")),
                        "erreur_calcul_simple_10_dernieres_min": erreur(predit.where("minutes <= 10"), "calcul_simple")})
    mlflow.spark.log_model(meilleur, artifact_path="modele", registered_model_name="flighteta")
    promouvoir(erreur(predit))
