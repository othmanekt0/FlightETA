FROM python:3.13-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2 requests==2.32.5 mysql-connector-python==9.4.0
COPY *.py .
CMD ["python", "avions.py"]
