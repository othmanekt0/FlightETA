FROM python:3.13-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
WORKDIR /app
COPY avions.py .
USER nobody
CMD ["python", "avions.py"]
