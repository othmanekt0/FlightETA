"""Retention: deletes what is older than 30 days.
Right to erasure: spark-submit rgpd.py 3 erases every trace of agent no. 3."""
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
    assert spark.sql(f"SELECT * FROM agents WHERE agent_id = {agent}").isEmpty(), "Delete the agent in MySQL first"
    print("Agent", agent, "erased")
else:
    for table, date in (("bronze", "ingere_a"), ("silver/positions", "position_a"), ("gold/predictions", "position_a")):
        spark.sql(f"DELETE FROM delta.`/lake/{table}` WHERE {date} < current_timestamp() - INTERVAL 30 DAYS")
    bronze = spark.read.format("delta").load("/lake/bronze").select("topic", "partition", "offset")
    (spark.read.format("delta").load("/lake/quarantaine").join(bronze, ["topic", "partition", "offset"], "left_semi")
        .write.format("delta").mode("overwrite").save("/lake/quarantaine"))
    # Once a day: group the small files, and erase the old versions older than 7 days
    if spark.sql("DESCRIBE HISTORY delta.`/lake/bronze`").where(
            "operation = 'VACUUM END' AND timestamp > current_timestamp() - INTERVAL 1 DAY").isEmpty():
        for table in ("silver/positions", "silver/agents", "silver/affectations", "quarantaine", "gold/predictions", "gold/approches", "bronze"):
            if table in ("bronze", "gold/predictions"):  # the only ones where the live stream adds without changing: no conflict
                spark.sql(f"OPTIMIZE delta.`/lake/{table}`")
            spark.sql(f"VACUUM delta.`/lake/{table}`")
    sql.execute("DELETE FROM positions WHERE position_a < now() - INTERVAL 30 DAY")
    print("Retention applied: 30 days")
