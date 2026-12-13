@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc1
set LOG=%OUT%\nhat-ky-tiep.txt
echo %time% PostgreSQL: VACUUM, do phia client > %LOG%
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres >> %LOG% 2>&1
timeout /t 25 /nobreak > nul
docker exec -i la-postgres psql -U loguser -d logdb < v2\sql\sau-tsvector.sql >> %LOG% 2>&1
python v2\pg_query_bench.py --reps 30 --out %OUT% >> %LOG% 2>&1
docker stop la-postgres >> %LOG% 2>&1
echo %time% Elasticsearch: do lai phia client >> %LOG%
docker start la-elasticsearch >> %LOG% 2>&1
:wait
timeout /t 10 /nobreak > nul
docker inspect --format "{{.State.Health.Status}}" la-elasticsearch | findstr /c:"healthy" | findstr /v /c:"unhealthy" > nul
if errorlevel 1 goto wait
timeout /t 30 /nobreak > nul
python v2\es_query_bench2.py --reps 30 --out %OUT%\es2 >> %LOG% 2>&1
docker stop la-elasticsearch >> %LOG% 2>&1
echo %time% XONG >> %LOG%
exit
