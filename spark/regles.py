# Un atterrissage : l'avion est bas, près de CDG, il descend dans l'axe des pistes (85° ou 265°)...
# et on ne le revoit plus en vol pendant 30 minutes
ATTERRISSAGES = """
    WITH en_vol AS (
        SELECT *, lead(position_a) OVER (PARTITION BY hex ORDER BY position_a) AS suivante
        FROM positions WHERE NOT au_sol)
    SELECT hex, vol, left(vol, 3) AS compagnie, type, vitesse_kmh,
           position_a + make_dt_interval(0, 0, 0, greatest(distance_km - 2, 0) / vitesse_kmh * 3600) AS atterri_a
    FROM en_vol
    WHERE altitude_m < 600 AND distance_km < 12 AND montee_m_min < 0 AND abs(cap % 180 - 85) < 10
      AND (suivante IS NULL OR suivante > position_a + INTERVAL 30 MINUTES)
      AND position_a < (SELECT max(position_a) FROM positions) - INTERVAL 2 MINUTES"""

# Ce que le modèle regarde pour prédire
VARIABLES = {
    "distance_km": "distance_km",
    "altitude_m": "altitude_m",
    "vitesse_kmh": "vitesse_kmh",
    "montee_m_min": "coalesce(montee_m_min, 0)",
    "est_km": "(lon - 2.5479) * 73",       # position à l'est de CDG
    "nord_km": "(lat - 49.0097) * 111.2",  # position au nord de CDG
    "cap_x": "sin(radians(cap))",          # direction de l'avion
    "cap_y": "cos(radians(cap))",
}
