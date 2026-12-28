"""Crée le compte admin et le dashboard métier, ou les met à jour s'ils existent déjà."""
import json, os
from superset.app import create_app

# Nom du graphique : (requête, type de graphique, réglages, largeur sur 12)
SOMME = lambda c: {"expressionType": "SQL", "sqlExpression": f"SUM({c})", "label": c}
MOYENNE = lambda c, nom: {"expressionType": "SQL", "sqlExpression": f"AVG({c})", "label": nom}
CUBE = "SELECT * FROM cube_atterrissages WHERE heure IS {} NULL AND compagnie IS {} NULL AND type IS {} NULL"
HEURES = CUBE.format("NOT", "", "").replace("*", "date_format(heure, '%d/%m %Hh') AS creneau, atterrissages")
ERREURS = """SELECT CASE WHEN reel < 5 THEN '1. moins de 5 min' WHEN reel < 10 THEN '2. de 5 à 10 min' ELSE '3. plus de 10 min' END AS avant,
    abs(predit - reel) AS modele, abs(calcul_simple - reel) AS simple FROM evaluation"""
APPROCHES = """SELECT vol, type, round(distance_km) AS distance_km, round(minutes, 1) AS minutes, porte, agent_id, role,
    CASE WHEN agent_id IS NULL THEN 'Personne prévu' ELSE 'OK' END AS equipe FROM approches"""
GRAPHIQUES = {
    "Atterrissages": (CUBE.format("", "", ""), "big_number_total", {"metric": SOMME("atterrissages")}, 4),
    "Erreur moyenne du modèle (min)": (ERREURS, "big_number_total", {"metric": MOYENNE("modele", "min"), "y_axis_format": ".2f"}, 4),
    "Vols en approche sans équipe": (APPROCHES, "big_number_total", {"metric": {"expressionType": "SQL", "label": "vols",
        "sqlExpression": "COALESCE(SUM(agent_id IS NULL), 0)"}}, 4),
    "Atterrissages par heure (UTC)": (HEURES, "echarts_timeseries_bar", {"x_axis": "creneau", "x_axis_sort": "creneau", "x_axis_sort_asc": True,
        "metrics": [SOMME("atterrissages")], "groupby": [], "show_legend": False}, 6),
    "Atterrissages par compagnie": (CUBE.format("", "NOT", ""), "echarts_timeseries_bar", {"x_axis": "compagnie", "metrics": [SOMME("atterrissages")],
        "groupby": [], "x_axis_sort": "atterrissages", "x_axis_sort_asc": False, "row_limit": 10, "show_legend": False}, 6),
    "Atterrissages par type d'avion": (CUBE.format("", "", "NOT"), "pie", {"groupby": ["type"], "metric": SOMME("atterrissages"), "row_limit": 10}, 6),
    "Erreur (min) : modèle ou calcul simple": (ERREURS, "echarts_timeseries_bar", {"x_axis": "avant", "groupby": [], "x_axis_sort": "avant",
        "x_axis_sort_asc": True, "metrics": [MOYENNE("modele", "notre modèle"), MOYENNE("simple", "distance ÷ vitesse")]}, 6),
    "Qui arrive, et qui s'en occupe ?": (APPROCHES + " ORDER BY minutes", "table", {"query_mode": "raw", "all_columns":
        ["vol", "type", "distance_km", "minutes", "porte", "agent_id", "role", "equipe"], "row_limit": 50}, 12),
}

app = create_app()
with app.app_context():
    from superset import db, security_manager as comptes
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    def objet(classe, **cle):
        trouve = db.session.query(classe).filter_by(**cle).first() or classe(**cle)
        db.session.add(trouve)
        return trouve

    admin = comptes.find_user("admin") or comptes.add_user("admin", "Admin", "FlightETA", "admin@example.com",
                                                           comptes.find_role("Admin"), password=os.environ["SUPERSET_PASSWORD"])
    base = objet(Database, database_name="Gold")
    base.set_sqlalchemy_uri(f"mysql+pymysql://lecteur:{os.environ['MYSQL_LECTURE']}@mysql:3306/gold")
    db.session.flush()

    page = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
            "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}}
    graphiques, place = [], 12
    for i, (nom, (requete, forme, reglages, largeur)) in enumerate(GRAPHIQUES.items()):
        table = objet(SqlaTable, table_name=f"flighteta_{i}", database_id=base.id)
        table.sql = requete
        db.session.flush()
        table.fetch_metadata()
        graphique = objet(Slice, slice_name=nom)
        graphique.viz_type, graphique.datasource_type, graphique.datasource_id = forme, "table", table.id
        graphique.datasource_name = table.table_name
        graphique.params = json.dumps({"datasource": f"{table.id}__table", "viz_type": forme, "adhoc_filters": [],
                                       "time_range": "No filter", "row_limit": 1000, "color_scheme": "supersetColors", **reglages})
        graphique.query_context = None
        db.session.flush()
        graphiques.append(graphique)
        if place + largeur > 12:
            place, rang = 0, f"ROW-{i}"
            page[rang] = {"id": rang, "type": "ROW", "children": [], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            page["GRID_ID"]["children"].append(rang)
        place += largeur
        page[rang]["children"].append(f"CHART-{i}")
        page[f"CHART-{i}"] = {"id": f"CHART-{i}", "type": "CHART", "children": [], "parents": ["ROOT_ID", "GRID_ID", rang],
                              "meta": {"chartId": graphique.id, "width": largeur, "height": 20 if largeur == 4 else 45, "sliceName": nom}}

    dashboard = objet(Dashboard, slug="flighteta")
    dashboard.dashboard_title, dashboard.published = "FlightETA : tableau de bord métier", True
    dashboard.position_json, dashboard.slices = json.dumps(page), graphiques
    dashboard.json_metadata = json.dumps({"refresh_frequency": 60, "color_scheme": "supersetColors"})
    db.session.commit()
    print("Dashboard prêt : /superset/dashboard/flighteta/")
