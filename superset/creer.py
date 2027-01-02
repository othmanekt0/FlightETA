"""Creates the admin account and the business dashboard, or updates them if they already exist."""
import json, os
from superset.app import create_app

# Chart name: (query, chart type, settings, width out of 12)
SOMME = lambda c, nom: {"expressionType": "SQL", "sqlExpression": f"SUM({c})", "label": nom}
MOYENNE = lambda c, nom: {"expressionType": "SQL", "sqlExpression": f"AVG({c})", "label": nom}
CUBE = "SELECT * FROM cube_atterrissages WHERE heure IS {} NULL AND compagnie IS {} NULL AND type IS {} NULL"
HEURES = CUBE.format("NOT", "", "").replace("*", "date_format(heure, '%d/%m %Hh') AS creneau, atterrissages")
ERREURS = """SELECT CASE WHEN reel < 5 THEN '1. under 5 min' WHEN reel < 10 THEN '2. 5 to 10 min' ELSE '3. over 10 min' END AS avant,
    abs(predit - reel) AS modele, abs(calcul_simple - reel) AS simple FROM evaluation"""
APPROCHES = """SELECT vol, type, round(distance_km) AS distance_km, round(minutes, 1) AS minutes, porte, agent_id, role,
    CASE WHEN agent_id IS NULL THEN 'Nobody assigned' ELSE 'OK' END AS equipe FROM approches"""
GRAPHIQUES = {
    "Landings": (CUBE.format("", "", ""), "big_number_total", {"metric": SOMME("atterrissages", "landings")}, 4),
    "Average model error (min)": (ERREURS, "big_number_total", {"metric": MOYENNE("modele", "min"), "y_axis_format": ".2f"}, 4),
    "Flights on approach without a team": (APPROCHES, "big_number_total", {"metric": {"expressionType": "SQL", "label": "flights",
        "sqlExpression": "COALESCE(SUM(agent_id IS NULL), 0)"}}, 4),
    "Landings per hour (UTC)": (HEURES, "echarts_timeseries_bar", {"x_axis": "creneau", "x_axis_sort": "creneau", "x_axis_sort_asc": True,
        "metrics": [SOMME("atterrissages", "landings")], "groupby": [], "show_legend": False}, 6),
    "Landings per airline": (CUBE.format("", "NOT", ""), "echarts_timeseries_bar", {"x_axis": "compagnie", "metrics": [SOMME("atterrissages", "landings")],
        "groupby": [], "x_axis_sort": "landings", "x_axis_sort_asc": False, "row_limit": 10, "show_legend": False}, 6),
    "Landings per aircraft type": (CUBE.format("", "", "NOT"), "pie", {"groupby": ["type"], "metric": SOMME("atterrissages", "landings"), "row_limit": 10}, 6),
    "Error (min): model or simple calculation": (ERREURS, "echarts_timeseries_bar", {"x_axis": "avant", "groupby": [], "x_axis_sort": "avant",
        "x_axis_sort_asc": True, "metrics": [MOYENNE("modele", "our model"), MOYENNE("simple", "distance ÷ speed")]}, 6),
    "Who is arriving, and who takes care of it?": (APPROCHES + " ORDER BY minutes", "table", {"query_mode": "raw", "all_columns":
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
    dashboard.dashboard_title, dashboard.published = "FlightETA: business dashboard", True
    dashboard.position_json, dashboard.slices = json.dumps(page), graphiques
    dashboard.json_metadata = json.dumps({"refresh_frequency": 60, "color_scheme": "supersetColors"})
    db.session.commit()
    print("Dashboard ready: /superset/dashboard/flighteta/")
