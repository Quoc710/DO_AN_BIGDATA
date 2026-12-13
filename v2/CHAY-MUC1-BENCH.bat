@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc1
set LOG=%OUT%\nhat-ky-bench.txt
echo %time% do phia client trong container la-bench > %LOG%
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres la-bench >> %LOG% 2>&1
timeout /t 25 /nobreak > nul
docker exec la-bench mkdir -p /work/v2 /work/loadgen /work/out >> %LOG% 2>&1
docker cp v2\pg_query_bench.py la-bench:/work/v2/pg_query_bench.py >> %LOG% 2>&1
docker cp v2\es_query_bench2.py la-bench:/work/v2/es_query_bench2.py >> %LOG% 2>&1
docker cp loadgen\es_query_bench.py la-bench:/work/loadgen/es_query_bench.py >> %LOG% 2>&1
docker exec la-bench pip install psycopg2-binary >> %LOG% 2>&1
echo %time% PostgreSQL >> %LOG%
docker exec la-bench python3 /work/v2/pg_query_bench.py --host la-postgres --reps 30 --out /work/out/pg >> %LOG% 2>&1
docker cp la-bench:/work/out/pg %OUT%\ >> %LOG% 2>&1
docker stop la-postgres >> %LOG% 2>&1
echo %time% Elasticsearch >> %LOG%
docker start la-elasticsearch >> %LOG% 2>&1
:wait
timeout /t 10 /nobreak > nul
docker inspect --format "{{.State.Health.Status}}" la-elasticsearch | findstr /c:"healthy" | findstr /v /c:"unhealthy" > nul
if errorlevel 1 goto wait
timeout /t 30 /nobreak > nul
docker exec la-bench python3 /work/v2/es_query_bench2.py --es http://la-elasticsearch:9200 --reps 30 --out /work/out/es >> %LOG% 2>&1
docker cp la-bench:/work/out/es %OUT%\ >> %LOG% 2>&1
docker stop la-elasticsearch la-bench >> %LOG% 2>&1
echo %time% XONG >> %LOG%
exit
