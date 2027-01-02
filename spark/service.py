import os

URL = "jdbc:mysql://mysql:3306/gold?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true"
ACCES = {"user": "spark", "password": os.environ["MYSQL_PASSWORD"], "driver": "com.mysql.cj.jdbc.Driver"}


def publier(table, nom, mode="append"):
    """Copies a table into the serving database, read by Superset, Grafana and the 3D site."""
    table.write.option("truncate", "true").jdbc(URL, nom, mode, ACCES)
