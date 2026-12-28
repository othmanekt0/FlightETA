FROM apache/spark:4.0.5-python3 AS spark
USER root
RUN pip install --no-cache-dir great_expectations==1.25.0 mlflow==3.8.1 mysql-connector-python==9.4.0
ENV GX_ANALYTICS_ENABLED=false MLFLOW_DISABLE_TELEMETRY=true GIT_PYTHON_REFRESH=quiet PYSPARK_PYTHON=/usr/bin/python3

# Airflow a ses propres versions de bibliothèques : on l'isole dans /airflow
FROM spark AS airflow
RUN pip install --no-cache-dir virtualenv && virtualenv -q /airflow && /airflow/bin/pip install --no-cache-dir \
    apache-airflow==3.1.8 -c https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.10.txt
ENV PATH=/airflow/bin:$PATH AIRFLOW_HOME=/airflow/home
