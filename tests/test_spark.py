from datetime import datetime, timedelta

import pytest
from regles import ATTERRISSAGES, VARIABLES

COLONNES = ("hex STRING, vol STRING, type STRING, position_a TIMESTAMP, lat DOUBLE, lon DOUBLE, au_sol BOOLEAN, "
            "altitude_m DOUBLE, vitesse_kmh DOUBLE, montee_m_min DOUBLE, cap DOUBLE, distance_km DOUBLE")
DEBUT = datetime(2026, 12, 28, 12)


def position(hex, minute, altitude=400.0, distance=8.0, montee=-200.0, cap=265.0):
    return (hex, "AFR1", "A320", DEBUT + timedelta(minutes=minute), 49.0, 2.6, False, altitude, 240.0, montee, cap, distance)


def atterris(spark, *positions):
    temoin = position("temoin", 120, altitude=9000.0, distance=150.0)  # le flux continue après le dernier avion
    spark.createDataFrame([*positions, temoin], COLONNES).createOrReplaceTempView("positions")
    return spark.sql(ATTERRISSAGES).collect()


def test_atterrissage_detecte_et_date(spark):
    (vol,) = atterris(spark, position("a", 0, altitude=900.0, distance=14.0), position("a", 1))
    assert vol.compagnie == "AFR"
    # (8 km - 2 km) à 240 km/h = 1 min 30 après la dernière position
    assert vol.atterri_a == DEBUT + timedelta(minutes=2, seconds=30)


@pytest.mark.parametrize("approche", [
    {"altitude": 2000.0}, {"distance": 40.0}, {"montee": 300.0}, {"cap": 180.0},
], ids=["trop haut", "trop loin", "remonte", "pas dans l'axe"])
def test_ce_qui_n_est_pas_un_atterrissage(spark, approche):
    assert atterris(spark, position("a", 0, **approche)) == []


def test_un_avion_revu_en_vol_n_a_pas_atterri(spark):
    assert len(atterris(spark, position("a", 0), position("a", 5))) == 1  # une seule fois, pas deux


def test_variables_du_modele_jamais_vides(spark):
    lignes = spark.createDataFrame([position("a", 0, montee=None)], COLONNES)
    valeurs = lignes.selectExpr(*[f"{calcul} AS {nom}" for nom, calcul in VARIABLES.items()]).first()
    assert None not in valeurs and valeurs.montee_m_min == 0


def test_un_lot_rejoue_ne_cree_pas_de_doublon(spark, prediction, tmp_path):
    chemin = (tmp_path / "predictions").as_posix()
    for lot, _ in ((0, "premier essai"), (0, "rejoué après une panne"), (1, "lot suivant")):
        prediction.ajouter_une_fois(spark.createDataFrame([("a", lot)], "hex STRING, lot INT"), chemin, lot)
    assert sorted(l.lot for l in spark.read.format("delta").load(chemin).collect()) == [0, 1]
