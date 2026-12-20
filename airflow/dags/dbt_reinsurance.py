"""Étape 4 du pipeline : dbt run + dbt test toutes les 5 minutes (staging PG -> marts)."""
from datetime import datetime, timedelta
from airflow import DAG
try: from airflow.providers.standard.operators.bash import BashOperator  # Airflow 3
except ImportError: from airflow.operators.bash import BashOperator      # Airflow 2

ENV = {"DBT_PROFILES_DIR": "/opt/dbt", "DBT_TARGET_PATH": "/tmp/dbt_target", "DBT_LOG_PATH": "/tmp/dbt_logs"}
WAIT = "for i in $(seq 1 40); do command -v dbt >/dev/null && break; sleep 10; done"  # dbt installé au démarrage (_PIP_ADDITIONAL_REQUIREMENTS)

with DAG("dbt_reinsurance", schedule="*/5 * * * *", start_date=datetime(2026, 1, 1), catchup=False,
         max_active_runs=1, default_args={"retries": 1, "retry_delay": timedelta(seconds=30)}, tags=["dbt"]) as dag:
    run = BashOperator(task_id="dbt_run", bash_command=f"{WAIT}; cd /opt/dbt && dbt run", env=ENV, append_env=True)
    test = BashOperator(task_id="dbt_test", bash_command="cd /opt/dbt && dbt test", env=ENV, append_env=True)
    run >> test   # les marts sont reconstruits puis validés
