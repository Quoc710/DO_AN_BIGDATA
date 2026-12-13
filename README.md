# Direct-to-database vs Kafka, Spark and Elasticsearch for log ingestion

Code, configuration, measurement tool and raw results for a controlled benchmark of three ways to ingest and query application logs on one machine.

| System | Path of a log |
|---|---|
| **A1** | Spring Boot (`POST /logs`) inserts each log into PostgreSQL, row by row |
| **A2** | The same service inserts in batches of up to 100 rows (`POST /logs-batch`) |
| **B** | Spring Boot (`POST /logs-kafka`) publishes to Kafka, Spark Structured Streaming writes to Elasticsearch |

An open-loop load generator offers 1,000 to 8,000 logs/s (9 levels, 5 runs of 90 seconds each: 30 s warm-up and 60 s measured, 135 runs in total). We report loss rate, throughput, latency, per-container CPU and query time on 5 million documents.

![Pipeline B](./luongxuli-pipeline.png)

## Quick start (one click)

Requirements: Docker Desktop (Windows, Mac) or Docker Engine with the Compose plugin (Linux). You do not need Java or Python on the host. Use a machine with at least 12 CPU threads; system B alone is limited to 6.5 CPUs and about 6.4 GB RAM, plus 3 CPUs for the load generator.

```bash
# Windows: double-click CHAY-CONG-CU.bat
# Mac / Linux:
./chay-cong-cu.sh
```

The first start builds the images and takes 10 to 20 minutes. Then open <http://localhost:8090>, pick **Quick** or **Full**, check the CPU and RAM of each component (the defaults are the configuration used in the paper) and press **Start measuring**. The page, the log messages and the generated report are available in **English and Vietnamese** (language selector at the top right; the report can be re-opened in the other language from the list of measurements).

The tool measures A1, A2, B, the five queries and the long run, then writes `ket-qua-cong-cu/<time>-<name>/bao-cao.html` with tables, 95% confidence intervals, Mann-Whitney tests and charts.

## Second round (paper V2, Tables 6 to 13)

The V2 experiments (queries on non-repeating HDFS logs, stage latency, Kafka Connect instead of Spark, A2 with the same budget, 10 interleaved runs with statistics, fault injection and a 3-CPU receiver) have their own launcher: double-click `v2\CHAY-CONG-CU-V2.bat`, open <http://localhost:8091>, and start a section. The table of sections, commands and durations is in [v2/README.md](v2/README.md).

## Reproducing the numbers in the paper

| Result in the paper | How to reproduce with the tool |
|---|---|
| Main results, 135 runs (3 systems x 9 loads x 5 runs) and the 5 queries on 5 million documents | Mode **Full**, untick **Long run on a large table**, keep the default CPU and RAM. The tool prints an estimate of the duration before you start. |
| Long run, A1 at 2,500 logs/s for 30 minutes, empty table and 10-million-row table | Tick only **Long run on a large table**: 2,500 logs/s, 30 minutes, preload 10 (million rows). |

Our own raw results from the machine used in the paper (AMD Ryzen 5 7535HS, 6 cores / 12 threads, 31 GB RAM, Windows 11, Docker Desktop with Docker Engine 28.5.1; Docker saw 12 CPUs):

| Folder | Content |
|---|---|
| `ket-qua-cong-cu/20261118-1300-day-du/` | **The 135 runs** (`ket-qua-A.csv` 90 runs: A1 and A2; `ket-qua-B.csv` 45 runs), CPU per container (`docker-stats.csv`), query times (`truy-van-pg.csv`, `truy-van-es.csv`, `truy-van-es-tung-lan.csv`), the configuration (`cau-hinh.json`), the log (`nhat-ky.txt`) and the HTML report |
| `ket-qua-cong-cu/20261120-0321-chay-dai-30p/` | The long run (`chay-dai.csv` summary, `chay-dai-theo-phut.csv` per minute, `chay-dai-theo-doi.csv` PostgreSQL CPU and table size over time) |
| `ket-qua-cong-cu/20261118-1215-thu-nhanh/` | A short trial run of the tool (not used for the paper) |
| `ket-qua/` and `dot-do-dau/` | The first measurement round with manual PowerShell scripts (kept as an independent check) |
| `bench/reference/` | Numbers of the first round, drawn as faint lines in the reports for comparison |

To rebuild a report from raw files without Docker (Python 3.11, `pip install -r bench/requirements.txt`):

```bash
cd bench
python report.py ../ket-qua-cong-cu/20261118-1300-day-du en    # or: vi
```

### Column dictionary

Column names were kept as produced by the first version of the tool; several are Vietnamese abbreviations.

`ket-qua-A.csv`, `ket-qua-B.csv` (one row per run)

| Column | Meaning |
|---|---|
| `run_id` | `pg-<load>-r<k>` = A1, `pgb-<load>-r<k>` = A2, `kf-<load>-r<k>` = B |
| `rate` | Offered load, logs per second |
| `can_nhan` | Logs expected in the 60 s measured window (60 x rate) |
| `da_luu` | Logs actually stored in that window (A: rows in PostgreSQL; B: documents in Elasticsearch by the deadline, 60 s after the sender finished) |
| `ti_le_mat_pct` | Loss rate in percent = 100 x (1 - `da_luu` / `can_nhan`) |
| `throughput_log_per_s` | Logs stored during the 60 s window divided by 60 |
| `p50_ms`, `p95_ms`, `p99_ms`, `max_ms` | Latency percentiles: time stored minus time sent, per log (see below) |
| `he_thong` | `A1` or `A2` (only in `ket-qua-A.csv`) |
| `http_2xx` | Requests the service accepted (the 90 s run includes warm-up) |
| `sender_skipped` | Logs the load generator could not send in time (all 400 sender threads busy) |
| `visible_errors` | Requests that failed or timed out |
| `silent_loss` | (B only) accepted with HTTP 202 but not found in Elasticsearch by the deadline |
| `late_after_drain` | (B only) documents that arrived after the deadline |

`docker-stats.csv`: `container`, `cpu_tb_pct` (mean CPU percent over the measured window, 100 = one full CPU), `cpu_max_pct`, `mem_max_mib`, `so_mau` (number of samples, one every 5 seconds).

`truy-van-pg.csv`, `truy-van-es.csv`: `nhan` (`khong-index` = PostgreSQL without indexes, `co-index` = with indexes), `cau` (query), `so_lan` (repetitions), `trung_vi_ms` (median time reported by the database, `took` for Elasticsearch), `min_ms`, `max_ms`, `ket_qua` (result count; it must match between the two systems), `trung_vi_client_ms` (Elasticsearch only: median wall-clock time at the client, includes HTTP overhead).

`chay-dai.csv`: one row per long run: `nap_san` (rows preloaded), `phut` (minutes), `tong_dong_cuoi` (final row count), `dung_luong_mb`, loss, throughput, latency percentiles, `p99_max_ms` (largest per-minute p99), CPU of PostgreSQL and of the app, `autovacuum_lan_thay`, `checkpoint_tang`. Statistics start at minute 4 (the first 3 minutes are warm-up).

## Metric definitions

- **Open loop.** The load generator sends at a fixed rate whatever the system does; a request never waits for the previous one to be answered, so a slow system does not lower the offered load. If all 400 sender threads are busy waiting for answers, that log is skipped and counts as lost.
- **Window.** Each run lasts 90 s; log ids `30 x rate + 1` to `90 x rate` form the measured window.
- **Latency.** `stored_ts - sent_ts` per log. For A, `stored_ts` is the time PostgreSQL stored the row. For B, it is the time Elasticsearch received the document, so a log can be searchable up to about 1 s later (refresh interval 1 s). It is not the HTTP response time.
- **Loss.** Logs expected but not stored in the window. For B, `silent_loss` isolates logs that were acknowledged but never arrived.
- **Statistics.** 95% confidence intervals use the t distribution; differences use the two-sided Mann-Whitney test (`scipy.stats.mannwhitneyu`, default settings) with 5 runs per side and no correction for multiple comparisons. A non-significant result does not prove that two systems are equivalent.

## Configuration used in the paper

| Component | Image / version | CPU | RAM |
|---|---|---|---|
| PostgreSQL (A) | `postgres:16-alpine`, default settings | 1 | 512 MB |
| Receiver (A and B) | Spring Boot 3.3.5, Java 17 | 1.5 | 768 MB |
| Kafka (B) | `apache/kafka:3.8.0`, 1 broker, replication factor 1, 2 partitions, producer `acks=all` | 1 | 1 GB |
| Spark master (B) | `apache/spark:3.5.1`, Structured Streaming, 1 s trigger | 1 | 1.5 GB |
| Spark workers x 2 (B) | `apache/spark:3.5.1` | 0.75 each | 1 GB each |
| Elasticsearch (B) | 8.13.4, 1 shard, 0 replicas, refresh 1 s | 1.5 | 1,200 MB |
| Load generator + tool | `bench/` (Python 3.11, OpenJDK 17), 400 sender threads | 3 | |

System B (without PostgreSQL) is limited to 6.5 CPUs and about 6.4 GB RAM in total. The dataset `loadgen/apache_500k.jsonl.gz` is 2,000 Apache log lines from LogHub (Apache_2k) repeated 250 times: 500,000 lines with columns `log_id`, `service_id`, `level`, `message`. The 5 queries run on PostgreSQL with a GIN trigram index (`pg_trgm`) on `message` and B-tree indexes on `(level, ts)` and `(ts, service_id)` (see `q-index.sql`); `ILIKE` is used for text search. Full-text search with `tsvector` was not tested in this first-round tool; the paper V2 adds it (Table 6, `v2/README.md`).

Python packages of the tool are pinned in `bench/requirements.txt` (Flask 3.0.3, docker 7.1.0, pandas 2.2.2, numpy 1.26.4, SciPy 1.13.1, Matplotlib 3.9.0).

## Run by hand

Step-by-step commands for the first round (PowerShell scripts, manual Spark submit, query benchmarks) are in [GUIDE.md](GUIDE.md) (English) and [HUONG-DAN.md](HUONG-DAN.md) (Vietnamese).

## Repository layout

```
CHAY-CONG-CU.bat, chay-cong-cu.sh   start the one-click tool
docker-compose.yml                  all services; profiles: streaming, app, bench, redis
app/                                Spring Boot receiver (/logs, /logs-batch, /logs-kafka, /clock, /noop)
loadgen/                            LoadGen.java (open-loop generator), dataset, metric scripts for B
spark-jobs/                         Spark job Kafka -> Elasticsearch, topic and index setup
init/01-schema.sql                  PostgreSQL schema
q-*.sql, metrics*.sql, nap-bang-lon.sql   queries, indexes, metric SQL, table preload
bench/                              web tool (app.py), runner, report, i18n, lang/*.json, reference/
ket-qua-cong-cu/                    raw results of the tool (main results and long run)
ket-qua/, dot-do-dau/               first round: results and manual scripts
bao-cao/                            project report (Vietnamese)
```

## Languages of the tool

The interface, messages, run log and report text live in `bench/lang/<code>.json` (English text to translation). English is built into the code; `vi.json` is the Vietnamese translation. To add a language, run `python bench/i18n_check.py --template`, copy `bench/lang/_template.json` to `bench/lang/<code>.json`, translate the values, set `_name`, `_decimal` and `_thousands`, and run `python bench/i18n_check.py` to list what is still missing. The language appears in the selector without further changes.

## Known limitations of the first-round tool

This section describes the first-round tool (Tables 3 to 5). The second round in `v2/` measures query time at the client for both stores, adds a tsvector index, measures peak memory, and reconciles every write run by log id (see `v2/README.md`).

One machine and one session; the load generator and all systems share the same laptop. Kafka has a single broker and Elasticsearch has no replica, so durability is not equal across A and B (A answers after the PostgreSQL commit, B after Kafka acknowledges). Resources of PostgreSQL and Elasticsearch are not equal in the query test. Query times are reported by the databases, not measured at the client for both. Only CPU is analysed in depth. See the paper for the full list.

## License

MIT License, see [LICENSE](LICENSE).
