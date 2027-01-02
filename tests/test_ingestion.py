import sys

import pytest


@pytest.fixture
def historique(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["historique.py", "2026.12.27"])
    import historique
    return historique


@pytest.mark.parametrize("avion, garde", [
    ({"flight": "AFR78UC ", "t": "A320"}, True),
    ({"flight": "AFR78UC ", "t": "A320", "dbFlags": 1}, False),  # militaire ou protégé
    ({"flight": "FGKXA", "t": "C172"}, False),                   # avion privé
    ({"flight": "AFR78UC ", "t": "GLF6"}, False),                # jet d'affaires
    ({"t": "A320"}, False),                                      # pas de numéro de vol
])
def test_seuls_les_vols_de_ligne_sont_gardes(avion, garde):
    from avions import vol_de_ligne
    assert bool(vol_de_ligne(avion)) is garde


def test_distance_cdg(historique):
    assert historique.distance_cdg(49.0097, 2.5479) == 0
    assert historique.distance_cdg(48.7262, 2.3652) == pytest.approx(34.2, abs=0.5)  # Orly


def test_unites_et_filtres_de_l_historique(historique):
    avion = {"icao": "392af2", "t": "A320", "timestamp": 1798286400, "trace": [
        [0, 49.1, 2.9, 10000, 250, 90, 0, -1000, {"flight": "AFR78UC "}],
        [10, 49.1, 2.8, "ground", 10, 90, 0, None, None],  # le numéro de vol est repris de la ligne précédente
        [20, 43.6, 1.4, 10000, 250, 90, 0, 0, None],       # Toulouse : trop loin
        [30, 49.1, 2.8, None, 250, 90, 0, 0, None],        # altitude inconnue
    ]}
    vol, sol = historique.positions(avion)
    assert vol[1] == sol[1] == "AFR78UC"
    assert vol[7:10] == (pytest.approx(3048), pytest.approx(463), pytest.approx(-304.8))
    assert sol[6] is True and sol[7] == 0 and sol[9] == ""
