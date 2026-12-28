"""Catalogue de métadonnées. Les types et le nombre de lignes sont lus dans les tables, le reste est décrit ici."""
# table : (description, vient de, conservation)
TABLES = {
    "bronze": ("Messages bruts, tels que reçus", "Kafka : adsb.lol et Debezium", "30 jours"),
    "quarantaine": ("Lignes refusées par Great Expectations, avec la règle", "bronze", "30 jours"),
    "silver/positions": ("Positions d'avions propres, sans doublon", "bronze", "30 jours"),
    "silver/agents": ("État actuel des agents, sans nom ni contact", "bronze", "jusqu'à l'effacement"),
    "silver/affectations": ("État actuel du planning", "bronze", "jusqu'à l'effacement"),
    "gold/atterrissages": ("Atterrissages détectés à CDG", "silver/positions", "recalculé"),
    "gold/predictions": ("Minutes avant l'atterrissage, prédites par le modèle", "silver/positions + MLflow", "30 jours"),
    "gold/approches": ("Avions en approche avec porte et agent", "gold/predictions + silver/affectations + silver/agents", "recalculé"),
    "gold/cube_atterrissages": ("Atterrissages par heure, compagnie et type, avec les totaux", "gold/atterrissages", "recalculé"),
    "gold/evaluation": ("Prédiction comparée à l'atterrissage", "gold/predictions + gold/atterrissages", "recalculé"),
}
COLONNES = {
    "topic": "Topic Kafka d'origine", "valeur": "Message JSON d'origine", "partition": "Partition Kafka", "offset": "Numéro du message dans la partition",
    "ingere_a": "Heure d'arrivée dans Bronze", "regle": "Règle de qualité non respectée", "hex": "Identifiant de l'avion", "vol": "Numéro d'appel du vol",
    "type": "Type d'avion (code OACI)", "position_a": "Heure de la position (UTC)", "lat": "Latitude", "lon": "Longitude", "au_sol": "Vrai si l'avion est au sol",
    "altitude_m": "Altitude en mètres", "vitesse_kmh": "Vitesse au sol en km/h", "montee_m_min": "Montée (+) ou descente (-) en m/min",
    "cap": "Direction en degrés", "distance_km": "Distance jusqu'au centre de CDG", "agent_id": "Numéro de l'agent (pseudonyme)", "role": "Métier de l'agent",
    "affectation_id": "Numéro de l'affectation", "porte": "Porte d'embarquement", "statut": "PREVUE, EN_COURS ou TERMINEE",
    "atterri_a": "Heure d'atterrissage estimée (UTC)", "compagnie": "Code de la compagnie", "minutes": "Minutes prédites avant l'atterrissage",
    "atterrissage_prevu": "Heure d'atterrissage prédite (UTC)", "heure": "Heure de l'atterrissage (UTC), vide = toutes",
    "atterrissages": "Nombre d'atterrissages", "vitesse_moyenne": "Vitesse moyenne en approche finale (km/h)",
    "predit": "Minutes prédites", "reel": "Minutes jusqu'à l'atterrissage estimé", "calcul_simple": "Distance ÷ vitesse, en minutes",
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
