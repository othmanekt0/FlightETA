"""Metadata catalogue. The types and the number of rows are read from the tables; the rest is described here."""
# table : (description, vient de, conservation)
TABLES = {
    "bronze": ("Raw messages, as received", "Kafka: adsb.lol and Debezium", "30 days"),
    "quarantaine": ("Rows refused by Great Expectations, with the rule", "bronze", "30 days"),
    "silver/positions": ("Clean plane positions, no duplicates", "bronze", "30 days"),
    "silver/agents": ("Current state of the agents, no name or contact details", "bronze", "until erased"),
    "silver/affectations": ("Current state of the schedule", "bronze", "until erased"),
    "gold/atterrissages": ("Landings detected at CDG", "silver/positions", "recomputed"),
    "gold/predictions": ("Minutes before landing, predicted by the model", "silver/positions + MLflow", "30 days"),
    "gold/approches": ("Planes on approach with gate and agent", "gold/predictions + silver/affectations + silver/agents", "recomputed"),
    "gold/cube_atterrissages": ("Landings per hour, airline and type, with the totals", "gold/atterrissages", "recomputed"),
    "gold/evaluation": ("Prediction compared with the landing", "gold/predictions + gold/atterrissages", "recomputed"),
}
COLONNES = {
    "topic": "Original Kafka topic", "valeur": "Original JSON message", "partition": "Kafka partition", "offset": "Number of the message in the partition",
    "ingere_a": "Time of arrival in Bronze", "regle": "Quality rule that was broken", "hex": "Plane identifier", "vol": "Flight call sign",
    "type": "Aircraft type (ICAO code)", "position_a": "Time of the position (UTC)", "lat": "Latitude", "lon": "Longitude", "au_sol": "True if the plane is on the ground",
    "altitude_m": "Altitude in metres", "vitesse_kmh": "Ground speed in km/h", "montee_m_min": "Climb (+) or descent (-) in m/min",
    "cap": "Heading in degrees", "distance_km": "Distance to the centre of CDG", "agent_id": "Agent number (pseudonym)", "role": "Agent's job",
    "affectation_id": "Assignment number", "porte": "Boarding gate", "statut": "PREVUE (planned), EN_COURS (in progress) or TERMINEE (finished)",
    "atterri_a": "Estimated landing time (UTC)", "compagnie": "Airline code", "minutes": "Predicted minutes before landing",
    "atterrissage_prevu": "Predicted landing time (UTC)", "heure": "Hour of the landing (UTC), empty = all",
    "atterrissages": "Number of landings", "vitesse_moyenne": "Average speed on final approach (km/h)",
    "predit": "Predicted minutes", "reel": "Minutes until the estimated landing", "calcul_simple": "Distance ÷ speed, in minutes",
}


def catalogue(spark):
    lignes = []
    for nom, (description, source, conservation) in TABLES.items():
        table = spark.read.format("delta").load(f"/lake/{nom}")
        nombre = table.count()
        lignes += [(nom, description, source, conservation, nombre, c.name, c.dataType.simpleString(), COLONNES[c.name],
                    c.name == "agent_id" or (c.name == "valeur")) for c in table.schema]
    return spark.createDataFrame(lignes, "nom STRING, description STRING, source STRING, conservation STRING, lignes BIGINT, "
                                         "colonne STRING, type STRING, sens STRING, personnelle BOOLEAN")
