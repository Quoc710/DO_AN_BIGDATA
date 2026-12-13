@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc1
if not exist %OUT% mkdir %OUT%
set LOG=%OUT%\nhat-ky.txt
echo %time% bat dau muc 1 > %LOG%
docker info >nul 2>&1 || (echo Docker chua chay >> %LOG% & exit /b 1)
python -m pip install --user psycopg2-binary >> %LOG% 2>&1
python -c "import psycopg2" >> %LOG% 2>&1 || (echo THIEU psycopg2 >> %LOG% & exit /b 1)
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres >> %LOG% 2>&1
timeout /t 20 /nobreak > nul
docker cp loadgen\apache_500k.jsonl.gz la-postgres:/apache_500k.jsonl.gz >> %LOG% 2>&1
echo %time% nap 5 trieu dong vao PostgreSQL >> %LOG%
docker exec -i la-postgres psql -U loguser -d logdb -v copies=10 < q-nap.sql >> %LOG% 2>&1
echo %time% tao chi muc cu (trigram, btree) >> %LOG%
docker exec -i la-postgres psql -U loguser -d logdb < q-index.sql >> %LOG% 2>&1
echo %time% them tsvector va chi muc GIN >> %LOG%
docker exec -i la-postgres psql -U loguser -d logdb < v2\sql\tsvector.sql >> %LOG% 2>&1
echo %time% do truy van PostgreSQL phia client >> %LOG%
python v2\pg_query_bench.py --reps 30 --out %OUT% >> %LOG% 2>&1
echo %time% chuyen sang Elasticsearch >> %LOG%
docker stop la-postgres >> %LOG% 2>&1
docker start la-elasticsearch >> %LOG% 2>&1
:wait
timeout /t 10 /nobreak > nul
docker inspect --format "{{.State.Health.Status}}" la-elasticsearch | findstr /c:"healthy" | findstr /v /c:"unhealthy" > nul
if errorlevel 1 goto wait
echo %time% nap va do Elasticsearch >> %LOG%
python loadgen\es_query_bench.py --reps 30 --out %OUT%\es >> %LOG% 2>&1
docker stop la-elasticsearch >> %LOG% 2>&1
echo %time% XONG muc 1 >> %LOG%
exit
