FROM apache/spark:4.0.5-python3
USER root
RUN pip install --no-cache-dir great_expectations==1.25.0 mlflow==3.8.1
ENV GX_ANALYTICS_ENABLED=false MLFLOW_DISABLE_TELEMETRY=true GIT_PYTHON_REFRESH=quiet
