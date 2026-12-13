@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc2
mkdir %OUT% 2> nul
set LOG=%OUT%\nhat-ky.txt
echo %time% muc 2 HDFS > %LOG%
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres la-bench >> %LOG% 2>&1
timeout /t 25 /nobreak > nul
docker exec la-bench mkdir -p /work/v2 /work/loadgen /work/out /work/data >> %LOG% 2>&1
docker cp v2\hdfs_run.py la-bench:/work/v2/hdfs_run.py >> %LOG% 2>&1
docker cp v2\data\hdfs_5m.log.gz la-bench:/work/data/hdfs_5m.log.gz >> %LOG% 2>&1
docker cp loadgen\es_query_bench.py la-bench:/work/loadgen/es_query_bench.py >> %LOG% 2>&1
docker exec la-bench pip install psycopg2-binary >> %LOG% 2>&1
echo %time% PG nap >> %LOG%
docker exec la-bench python3 /work/v2/hdfs_run.py pg-load >> %LOG% 2>&1
echo %time% PG do >> %LOG%
docker exec la-bench python3 /work/v2/hdfs_run.py pg-bench --reps 30 >> %LOG% 2>&1
docker stop la-postgres >> %LOG% 2>&1
echo %time% ES nap >> %LOG%
docker start la-elasticsearch >> %LOG% 2>&1
:wait
timeout /t 10 /nobreak > nul
docker inspect --format "{{.State.Health.Status}}" la-elasticsearch | findstr /c:"healthy" | findstr /v /c:"unhealthy" > nul
if errorlevel 1 goto wait
docker exec la-bench python3 /work/v2/hdfs_run.py es-load >> %LOG% 2>&1
echo %time% ES do >> %LOG%
timeout /t 30 /nobreak > nul
docker exec la-bench python3 /work/v2/hdfs_run.py es-bench --reps 100 >> %LOG% 2>&1
docker cp la-bench:/work/out/. %OUT%\ >> %LOG% 2>&1
docker stop la-elasticsearch la-bench >> %LOG% 2>&1
echo %time% XONG >> %LOG%
exit
