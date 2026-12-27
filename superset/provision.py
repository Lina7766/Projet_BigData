import json
import os

from flask import g
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from superset.app import create_app
from superset.extensions import appbuilder, db

from superset_config import local_secret


TITLE = "Impact de la réduction du débit sur les gels vidéo"
SLUG = "impact-reduction-debit-gels-video"
CHART_TITLE = "Durée de gel de la caméra principale"
DATASET_NAME = "Comparaison des deux replays vidéo"
DATASET_SQL = """
SELECT broadcast_id,
       concat(
           CASE broadcast_id
               WHEN 'verify-58be67bdc6-baseline' THEN 'Sans intervention'
               WHEN 'verify-58be67bdc6-mitigated' THEN 'Avec intervention'
           END,
           ' · ', trim_scale(round(primary_freeze_seconds, 3)), ' s'
       ) AS scenario,
       primary_freeze_seconds
FROM analytics.broadcast_freezes
WHERE broadcast_id IN ('verify-58be67bdc6-baseline', 'verify-58be67bdc6-mitigated')
""".strip()


def layout_for(chart_id):
    chart_key = f"CHART-{chart_id}"
    return {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {
            "id": "GRID_ID", "type": "GRID", "children": ["ROW-comparison"], "parents": ["ROOT_ID"],
        },
        "ROW-comparison": {
            "id": "ROW-comparison", "type": "ROW", "children": [chart_key],
            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        chart_key: {
            "id": chart_key, "type": "CHART", "children": [],
            "parents": ["ROOT_ID", "GRID_ID", "ROW-comparison"],
            "meta": {"chartId": chart_id, "sliceName": CHART_TITLE, "width": 12, "height": 44},
        },
    }


def provision():
    # Superset initializes its metadata encryption before these models can be imported.
    from superset.connectors.sqla.models import SqlaTable, TableColumn
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    security = appbuilder.sm
    admin = security.find_user(username="admin")
    if admin is None:
        admin = security.add_user(
            "admin", "Project", "Admin", "admin@localhost", security.find_role("Admin"),
            password=local_secret("admin-password"),
        )
    if not admin:
        raise RuntimeError("Could not initialize the local Superset administrator.")
    g.user = admin

    url = URL.create(
        "postgresql+psycopg2", username="telemetry_superset", password=os.environ["SUPERSET_DB_PASSWORD"],
        host="postgres", database="telemetry",
        query={"options": "-c default_transaction_read_only=on"},
    )
    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            connection.execute(text(f"SELECT * FROM ({DATASET_SQL}) AS telemetry_check LIMIT 1")).fetchall()
    finally:
        engine.dispose()

    database = db.session.query(Database).filter_by(database_name="Telemetry PostgreSQL").one_or_none()
    if database is None:
        database = Database(database_name="Telemetry PostgreSQL")
        db.session.add(database)
    database.set_sqlalchemy_uri(url.render_as_string(hide_password=False))
    db.session.flush()

    dataset = db.session.query(SqlaTable).filter_by(database_id=database.id, table_name=DATASET_NAME).one_or_none()
    if dataset is None:
        dataset = SqlaTable(table_name=DATASET_NAME, database=database, owners=[admin])
        dataset.columns = [
            TableColumn(column_name="broadcast_id", type="TEXT", groupby=True, filterable=True),
            TableColumn(column_name="scenario", type="TEXT", groupby=True, filterable=True),
            TableColumn(column_name="primary_freeze_seconds", type="NUMERIC", groupby=False, filterable=True),
        ]
        db.session.add(dataset)
    dataset.sql = DATASET_SQL
    db.session.flush()

    chart = db.session.query(Slice).filter_by(datasource_id=dataset.id, slice_name=CHART_TITLE).one_or_none()
    if chart is None:
        chart = Slice(slice_name=CHART_TITLE, datasource_id=dataset.id, datasource_type="table", owners=[admin])
        db.session.add(chart)
    chart.viz_type = "echarts_timeseries_bar"
    db.session.flush()
    chart.params = json.dumps({
        "viz_type": chart.viz_type,
        "slice_id": chart.id,
        "datasource": f"{dataset.id}__table",
        "x_axis": "scenario",
        "x_axis_force_categorical": True,
        "x_axis_label_interval": 0,
        "x_axis_sort": "Valeur",
        "x_axis_sort_asc": False,
        "metrics": [{
            "expressionType": "SQL",
            "sqlExpression": "MAX(primary_freeze_seconds)",
            "label": "Gel de la caméra principale",
            "optionName": "metric_primary_freeze_seconds",
        }],
        "groupby": [],
        "adhoc_filters": [],
        "time_range": "No filter",
        "row_limit": 10,
        "order_desc": True,
        "orientation": "vertical",
        "color_scheme": "supersetColors",
        "show_legend": False,
        "show_value": True,
        "y_axis_title": "Durée du gel (secondes)",
        "y_axis_format": ",.0f",
    })

    dashboard = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
    if dashboard is None:
        dashboard = Dashboard(slug=SLUG, owners=[admin])
        db.session.add(dashboard)
    dashboard.dashboard_title = TITLE
    dashboard.published = True
    dashboard.slices = [chart]
    dashboard.position_json = json.dumps(layout_for(chart.id))
    dashboard.json_metadata = dashboard.json_metadata or json.dumps({"native_filter_configuration": []})
    db.session.commit()
    print(f"Dashboard ready at /superset/dashboard/{SLUG}/ (chart {chart.id})")


if __name__ == "__main__":
    with create_app().app_context():
        provision()
