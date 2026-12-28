FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python pymysql==1.1.2
COPY superset_config.py /app/pythonpath/
COPY creer.py /app/creer.py
USER superset
CMD ["sh", "-c", "superset db upgrade && superset init && (until python /app/creer.py; do sleep 60; done &) && exec gunicorn -w 1 --threads 8 --timeout 120 -b 0.0.0.0:8088 'superset.app:create_app()'"]
