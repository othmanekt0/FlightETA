import os

URL = "jdbc:mysql://mysql:3306/gold?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true"
ACCES = {"user": "spark", "password": os.environ["MYSQL_PASSWORD"], "driver": "com.mysql.cj.jdbc.Driver"}


def publier(table, nom, mode="append"):
    """Copie une table dans la base de service, lue par Superset, Grafana et le site 3D."""
    table.write.option("truncate", "true").jdbc(URL, nom, mode, ACCES)
