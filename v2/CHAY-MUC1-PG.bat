@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc1
set LOG=%OUT%\nhat-ky-pg.txt
echo %time% chay lai phan PostgreSQL > %LOG%
docker stop la-elasticsearch >> %LOG% 2>&1
docker start la-postgres >> %LOG% 2>&1
timeout /t 25 /nobreak > nul
docker exec -i la-postgres psql -U loguser -d logdb < v2\sql\sau-tsvector.sql >> %LOG% 2>&1
echo %time% do truy van PostgreSQL phia client >> %LOG%
python v2\pg_query_bench.py --reps 30 --out %OUT% >> %LOG% 2>&1
docker stop la-postgres >> %LOG% 2>&1
echo %time% XONG phan PostgreSQL >> %LOG%
exit
