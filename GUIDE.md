# Fastest way: the one-click measurement tool

You only need Docker Desktop. Double-click `CHAY-CONG-CU.bat` (Mac, Linux: `./chay-cong-cu.sh`); the browser opens http://localhost:8090.
The page, messages, run log and report are available in English and Vietnamese (language selector at the top right).
Choose Quick or Full (the 135 main runs of the paper: mode Full with "Long run on a large table" unticked), enter the CPU and RAM of each component (the defaults are exactly the configuration in the paper) and press Start measuring.
The tool measures A row by row, A batched, B (Kafka, Spark, Elasticsearch), the queries on 5 million rows and the long run on a large table,
then writes a report with charts to `ket-qua-cong-cu/<time>-<name>/bao-cao.html`. Details: section 21 of `bao-cao/bao-cao-final.docx` (Vietnamese). Overview, how to reproduce the 135 runs and the CSV column dictionary: [README.md](README.md).

The rest of this file is the manual procedure of the first measurement round. Its PowerShell scripts are in `dot-do-dau/` (see `dot-do-dau/DOC-TRUOC.md`, Vietnamese).

# Baseline: Spring Boot -> PostgreSQL

Unpack this set into the DO_AN_BIGDATA repository folder, next to docker-compose.yml.

```
DO_AN_BIGDATA/
  docker-compose.yml        (copy of docker-compose_new.yml)
  init/01-schema.sql        table app_log
  app/                      Spring Boot baseline (POST /logs, POST /noop, GET /clock)
  loadgen/LoadGen.java      load generator, run directly with java, no build needed
  loadgen/apache_500k.jsonl.gz (compressed dataset, LoadGen reads it directly)
  metrics.sql               computes loss rate, throughput, p50/p95/p99
```

## Commands (PowerShell, from the repository folder)

```powershell
cd $HOME\DO_AN_BIGDATA                           # docker-compose.yml is already there
docker compose up -d                              # start PostgreSQL
docker exec -it la-postgres psql -U loguser -d logdb -c "\d app_log"
docker compose --profile app up -d --build        # start the app (a few minutes the first time)
curl.exe http://localhost:8085/clock              # must return {"db_ms":...}
docker cp metrics.sql la-postgres:/metrics.sql    # copy the metrics file into the container, once

cd loadgen
# check the load-generator machine (does not write to the database)
java LoadGen.java --file apache_500k.jsonl.gz --rate 10000 --duration 30 --run-id noop-10000 --path /noop
# one real run (90 seconds = 30 s warm-up + 60 s measured)
docker exec -it la-postgres psql -U loguser -d logdb -c "TRUNCATE app_log"
java LoadGen.java --file apache_500k.jsonl.gz --rate 1000 --run-id pg-1000-r1
docker exec -it la-postgres psql -U loguser -d logdb -v run=pg-1000-r1 -v rate=1000 -f /metrics.sql
```

Use a new run_id for every run. Finish measuring before you TRUNCATE for the next run.


## Run the pipeline Spring Boot -> Kafka -> Spark -> Elasticsearch
![Pipeline flow](./luongxuli-pipeline.png)
### 1. Start the services

Open Docker Desktop, then run:

```powershell
docker compose --profile streaming --profile app up -d --build
docker compose ps
```

Wait until Kafka and Elasticsearch show `healthy`. Check Spring Boot:

```powershell
curl.exe http://localhost:8085/clock
```

You must get JSON with `db_ms`. Port 8085 is the port of the app.

### 2. Prepare Kafka and Elasticsearch

Run only after Kafka and Elasticsearch are `healthy`:

```powershell
.\spark-jobs\setup_topic.ps1
python .\spark-jobs\setup_es.py
```

### 3. Run Spark on two workers

Open a **second PowerShell** in the repository root. Run this command and keep the window open during the measurement:

```powershell
docker exec -it la-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --conf spark.jars.ivy=/tmp/spark-ivy `
  --conf spark.executor.memoryOverhead=128m `
  --driver-memory 512m `
  --executor-memory 512m `
  --total-executor-cores 2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 `
  /opt/spark-jobs/logs_to_es.py
```

Open [http://localhost:8081](http://localhost:8081). Start sending load only when the application `logs-kafka-to-elasticsearch` is `RUNNING` and both workers are `ALIVE`.

### 4. Send logs and read the results

Open a **third PowerShell**:

```powershell
cd .\loadgen
java .\LoadGen.java --file .\apache_500k.jsonl.gz --rate 1000 --duration 90 --run-id kf-1000-r1 --path /logs-kafka
```

`--duration 90` is 30 s of warm-up plus 60 s of measurement. Use a new `run-id` for every run. If LoadGen reports only a few `OK` logs, or many timeouts and skipped logs, that run did not reach 1,000 logs/s. You can change the duration to fit your needs.

When LoadGen finishes, still in the `loadgen` folder, compute the metrics:

```powershell
python .\metrics_pipeline.py --run-id kf-1000-r1 --rate 1000 --wait-drain
```

This waits for Spark to process the remaining logs and for Elasticsearch to refresh, then prints the result and appends it to `ket-qua/tong-hop-pipeline.csv`.

- **Throughput:** logs stored in the measured window divided by 60 seconds.
- **p50/p95/p99:** time from the moment the log is created to the moment Elasticsearch receives the document. A log can become searchable about one second later because of the refresh.
- **Silent loss:** logs for which Spring returned `202` but that are not found in Elasticsearch before the deadline.
- **Visible errors and skipped logs:** see the LoadGen summary.

Keep Spark, Kafka and Elasticsearch running during the whole run. Run one run at a time, never two load generators together. When you change the rate, change `--rate` and use a new `run-id` in both commands.

### If something fails

```powershell
docker compose ps
curl.exe http://localhost:8085/clock
```

If the app does not answer, check the container `la-app`. If Spark is not `RUNNING` or a worker is not `ALIVE`, do not send load. Do not use `local[*]`: that mode does not send tasks to the two workers.


### 5. Automatic measurement of 6 load levels x 5 runs (first round, up to 5,000 logs/s)

These are the scripts of the first round. The main results of the paper (9 levels up to 8,000 logs/s, 135 runs) were measured with the one-click tool at the top of this file.

After steps 1 to 3 (services healthy, topic and template ready, Spark job `RUNNING`, 2 workers `ALIVE`), in the repository root:

```powershell
# one trial run
powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-pipeline.ps1 -Rates "1000" -Repeats 1 -Tag thu
# full run (about 2 hours)
powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-pipeline.ps1
```

For every run: send load for 90 seconds to `/logs-kafka`, record CPU/RAM of every container every 5 seconds, wait 60 seconds for the pipeline to drain, run `metrics_pipeline.py`, delete that run's index, rest 30 seconds. Results: `ket-qua/tong-hop-pipeline.csv` (measurements) and `ket-qua/pipeline/docker-stats-tong-hop.csv` (mean CPU of each container in the 60 measured seconds, to find the bottleneck).

Measure on a machine with enough resources: system B (without PostgreSQL) asks for 6.5 CPUs and about 6.4 GB RAM in total according to the current `docker-compose.yml`, plus 3 CPUs for the load generator. Redis is not used during measurement (it moved to the `redis` profile).

### 6. Measure the 5 queries on Elasticsearch

```powershell
docker stop la-spark-master la-spark-worker-1 la-spark-worker-2 la-kafka la-app   # so Elasticsearch does not compete for CPU
powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-truy-van-es.ps1
```

This loads 5 million documents identical to the `log_q` table of PostgreSQL (`q-nap.sql`), force-merges, runs the 5 queries (match_phrase, terms, range, sort), each with 2 warm-up runs and 10 measured runs, `request_cache=false`, and takes the median `took`. The result counts must match PostgreSQL: 80,000; 1,347,500; 2 groups; 6 groups; 100 rows. Result: `ket-qua/truy-van-es.csv`.

### Re-measure system A on the same machine

Stop the containers of B first (`docker compose --profile streaming stop`), then run the baseline scripts in `dot-do-dau/` as before. The app is now on port 8085.
