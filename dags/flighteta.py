from datetime import datetime
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SPARK = "/opt/spark/bin/spark-submit /app/"

with DAG("flighteta", schedule="@hourly", start_date=datetime(2026, 12, 1), catchup=False, max_active_runs=1,
         params={"entrainer": False}, default_args={"retries": 1}):
    ingestion = BashOperator(task_id="verifier_ingestion", bash_command=
        "curl -sf http://debezium:8083/connectors/aeroport/status | grep -q '\"tasks\":\\[{\"id\":0,\"state\":\"RUNNING\"'")
    gold = BashOperator(task_id="calculer_gold", bash_command=SPARK + "gold.py")
    controle = BashOperator(task_id="controler_gold", bash_command=SPARK + "controle.py")
    conservation = BashOperator(task_id="appliquer_rgpd", bash_command=SPARK + "rgpd.py")
    # Le dimanche à 3 h, ou à la demande avec {"entrainer": true}
    modele = BashOperator(task_id="entrainer_modele", skip_on_exit_code=99, bash_command=
        "[ $(date +%u%H) = 703 ] || [ {{ params.entrainer }} = True ] || exit 99; " + SPARK + "entrainement.py")

    ingestion >> gold >> controle >> conservation >> modele
