#!/bin/bash
# Serving database: Spark publishes Gold there; the dashboards and the site read it but cannot change it
mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
CREATE DATABASE IF NOT EXISTS gold;
CREATE TABLE IF NOT EXISTS gold.positions (
  hex VARCHAR(8), vol VARCHAR(12), type VARCHAR(6), position_a TIMESTAMP(6) NULL, lat DOUBLE, lon DOUBLE, cap DOUBLE,
  altitude_m DOUBLE, vitesse_kmh DOUBLE, distance_km DOUBLE, minutes DOUBLE, atterrissage_prevu TIMESTAMP(6) NULL,
  porte VARCHAR(5), agent_id INT, role VARCHAR(30), publie_a TIMESTAMP(6) NULL, INDEX (position_a));
CREATE USER IF NOT EXISTS 'spark'@'%' IDENTIFIED BY '$MYSQL_PASSWORD';
GRANT ALL ON gold.* TO 'spark'@'%';
CREATE USER IF NOT EXISTS 'lecteur'@'%' IDENTIFIED BY '$MYSQL_LECTURE';
GRANT SELECT ON gold.* TO 'lecteur'@'%';
SQL
