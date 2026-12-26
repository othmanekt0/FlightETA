"""Vérifie le filtre RGPD : python ingestion/test_avions.py"""
from avions import est_vol_de_ligne as ok

assert ok({"flight": "AFR1234 ", "t": "A320"})
assert ok({"flight": "HOP45AB ", "t": "E190"})
assert not ok({"flight": "FHVDO   ", "t": "TBM9"})               # avion privé
assert not ok({"flight": "NJE123A ", "t": "C56X"})               # jet d'affaires
assert not ok({"flight": "CTM1234 ", "t": "A332", "dbFlags": 1})  # militaire
assert not ok({"flight": "SAM12   ", "t": "A139"})               # hélicoptère
assert not ok({"t": "A320"}) and not ok({"flight": "AFR1234 "})  # information manquante
print("Filtre OK")
