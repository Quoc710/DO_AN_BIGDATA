@echo off
cd /d "%~dp0.."
set LOG=v2\ket-qua\kiem-tap-id-log.txt
echo %time% bat dau > %LOG%
docker start la-postgres la-elasticsearch la-bench >> %LOG% 2>&1
:cho
timeout /t 10 /nobreak > nul
docker inspect --format "{{.State.Health.Status}}" la-elasticsearch | findstr /c:"healthy" | findstr /v /c:"unhealthy" > nul
if errorlevel 1 goto cho
timeout /t 15 /nobreak > nul
docker exec la-bench mkdir -p /work/v2 /work/out >> %LOG% 2>&1
docker cp v2\kiem_tap_id.py la-bench:/work/v2/kiem_tap_id.py >> %LOG% 2>&1
docker exec la-bench pip install -q psycopg2-binary >> %LOG% 2>&1
echo %time% so tap ID >> %LOG%
docker exec -e PG_HOST=la-postgres -e ES_URL=http://la-elasticsearch:9200 -e OUT_FILE=/work/out/kiem-tap-id.txt la-bench python3 /work/v2/kiem_tap_id.py >> %LOG% 2>&1
docker cp la-bench:/work/out/kiem-tap-id.txt v2\ket-qua\kiem-tap-id.txt >> %LOG% 2>&1
docker stop la-elasticsearch la-postgres la-bench >> %LOG% 2>&1
echo %time% XONG >> %LOG%
