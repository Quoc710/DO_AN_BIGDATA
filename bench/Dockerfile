# Container dieu khien cong cu do: web (cong 8090) + bo ban tai LoadGen.java + tinh so va ve bieu do.
# Build context la thu muc goc repo (docker-compose.yml: context: ., dockerfile: bench/Dockerfile).
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jdk-headless && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/bench
COPY bench/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY loadgen/LoadGen.java loadgen/apache_500k.jsonl.gz loadgen/metrics_pipeline.py loadgen/es_query_bench.py ./loadgen/
COPY metrics-csv.sql q-nap.sql q-index.sql q-do.sql nap-bang-lon.sql metrics-theo-phut.sql ./sql/
COPY bench/ ./
ENV PYTHONUNBUFFERED=1 BENCH_DATA=/data
EXPOSE 8090
CMD ["python", "app.py"]
