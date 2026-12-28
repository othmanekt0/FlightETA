"""Conservation : supprime ce qui a plus de 30 jours.
Droit à l'effacement : spark-submit rgpd.py 3 efface toute trace de l'agent n° 3."""
import os, sys
import mysql.connector
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base = mysql.connector.connect(host="mysql", user="spark", password=os.environ["MYSQL_PASSWORD"], database="gold", autocommit=True)
sql = base.cursor()

if len(sys.argv) > 1:
    agent = int(sys.argv[1])
    for table in ("bronze", "quarantaine"):
        spark.sql(f"""DELETE FROM delta.`/lake/{table}` WHERE topic LIKE 'cdc.%'
            AND {agent} IN (get_json_object(valeur, '$.before.agent_id'), get_json_object(valeur, '$.after.agent_id'))""")
    sql.execute("UPDATE positions SET agent_id = NULL, role = NULL WHERE agent_id = %s", (agent,))
    spark.read.format("delta").load("/lake/silver/agents").createOrReplaceTempView("agents")
    assert spark.sql(f"SELECT * FROM agents WHERE agent_id = {agent}").isEmpty(), "Supprimer d'abord l'agent dans MySQL"
    print("Agent", agent, "effacé")
else:
    for table, date in (("bronze", "ingere_a"), ("silver/positions", "position_a"), ("gold/predictions", "position_a")):
        spark.sql(f"DELETE FROM delta.`/lake/{table}` WHERE {date} < current_timestamp() - INTERVAL 30 DAYS")
    bronze = spark.read.format("delta").load("/lake/bronze").select("topic", "partition", "offset")
    (spark.read.format("delta").load("/lake/quarantaine").join(bronze, ["topic", "partition", "offset"], "left_semi")
        .write.format("delta").mode("overwrite").save("/lake/quarantaine"))
    # Une fois par jour : regrouper les petits fichiers, et effacer les anciennes versions de plus de 7 jours
    if spark.sql("DESCRIBE HISTORY delta.`/lake/bronze`").where(
            "operation = 'VACUUM END' AND timestamp > current_timestamp() - INTERVAL 1 DAY").isEmpty():
        for table in ("silver/positions", "silver/agents", "silver/affectations", "quarantaine", "gold/predictions", "gold/approches", "bronze"):
            if table in ("bronze", "gold/predictions"):  # les seules où le direct ajoute sans modifier : aucun conflit
                spark.sql(f"OPTIMIZE delta.`/lake/{table}`")
            spark.sql(f"VACUUM delta.`/lake/{table}`")
    sql.execute("DELETE FROM positions WHERE position_a < now() - INTERVAL 30 DAY")
    print("Conservation appliquée : 30 jours")
