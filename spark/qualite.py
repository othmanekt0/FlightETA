import os
import great_expectations as gx
import great_expectations.expectations as gxe

REGLES = {
    "avions.positions": [
        gxe.ExpectColumnValuesToNotBeNull(column="lat"),
        gxe.ExpectColumnValuesToNotBeNull(column="altitude_m"),
        gxe.ExpectColumnValuesToNotBeNull(column="vitesse_kmh"),
        gxe.ExpectColumnValuesToNotBeNull(column="distance_km"),
        gxe.ExpectColumnValuesToBeBetween(column="altitude_m", min_value=-500, max_value=15000),
        gxe.ExpectColumnValuesToBeBetween(column="vitesse_kmh", min_value=0, max_value=1300),
        gxe.ExpectColumnValuesToBeBetween(column="distance_km", min_value=0, max_value=float(os.environ.get("DISTANCE_MAX", 190))),
    ],
    "cdc.aeroport.affectations": [
        gxe.ExpectColumnValuesToNotBeNull(column="porte"),
        gxe.ExpectColumnValuesToBeInSet(column="statut", value_set=["PREVUE", "EN_COURS", "TERMINEE"]),
    ],
}
SUITES = {topic: gx.ExpectationSuite(name=topic, expectations=regles) for topic, regles in REGLES.items()}
LOT = (gx.get_context().data_sources.add_spark("spark").add_dataframe_asset("lignes")
       .add_batch_definition_whole_dataframe("lot"))


def controler(lignes, topic):
    """Renvoie la liste des lignes fausses : (règle, partition, offset)."""
    bilan = LOT.get_batch({"dataframe": lignes}).validate(SUITES[topic], result_format={
        "result_format": "COMPLETE", "unexpected_index_column_names": ["partition", "offset"]})
    rejets = []
    for r in bilan.results:
        fausses = r.result.get("unexpected_index_list") or []
        if not r.success and not fausses:
            raise RuntimeError(f"Contrôle impossible : {r}")
        regle = f"{r.expectation_config.kwargs['column']} : {r.expectation_config.type}"
        rejets += [(regle, f["partition"], f["offset"]) for f in fausses]
    return rejets
