@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc2
set LOG=%OUT%\nhat-ky-pg.txt
echo %time% PG lai > %LOG%
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres la-bench >> %LOG% 2>&1
timeout /t 25 /nobreak > nul
docker cp v2\hdfs_run.py la-bench:/work/v2/hdfs_run.py >> %LOG% 2>&1
echo %time% PG nap >> %LOG%
docker exec la-bench python3 /work/v2/hdfs_run.py pg-load >> %LOG% 2>&1
echo %time% PG do >> %LOG%
docker exec la-bench python3 /work/v2/hdfs_run.py pg-bench --reps 30 >> %LOG% 2>&1
docker cp la-bench:/work/out/. %OUT%\ >> %LOG% 2>&1
docker stop la-postgres la-bench >> %LOG% 2>&1
echo %time% XONG >> %LOG%
exit
