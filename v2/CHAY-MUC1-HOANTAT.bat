@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc1
set LOG=%OUT%\nhat-ky-hoantat.txt
echo %time% Q3 va do lai ES > %LOG%
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres la-bench >> %LOG% 2>&1
timeout /t 25 /nobreak > nul
docker cp v2\q3_check.py la-bench:/work/v2/q3_check.py >> %LOG% 2>&1
docker exec la-bench python3 /work/v2/q3_check.py >> %LOG% 2>&1
docker stop la-postgres >> %LOG% 2>&1
echo %time% Elasticsearch 100 lan >> %LOG%
docker start la-elasticsearch >> %LOG% 2>&1
:wait
timeout /t 10 /nobreak > nul
docker inspect --format "{{.State.Health.Status}}" la-elasticsearch | findstr /c:"healthy" | findstr /v /c:"unhealthy" > nul
if errorlevel 1 goto wait
timeout /t 60 /nobreak > nul
docker exec la-bench python3 /work/v2/es_query_bench2.py --es http://la-elasticsearch:9200 --reps 100 --out /work/out/es3 >> %LOG% 2>&1
docker cp la-bench:/work/out/es3 %OUT%\ >> %LOG% 2>&1
docker stop la-elasticsearch la-bench >> %LOG% 2>&1
echo %time% XONG >> %LOG%
exit
