import os
import pymysql

pymysql.install_as_MySQLdb()  # Superset attend MySQLdb pour lire les types de colonnes

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
TALISMAN_ENABLED = False  # http simple : accessible depuis ce PC seulement
