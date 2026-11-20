@echo off
cd /d "%~dp0"
if not exist ket-qua-cong-cu mkdir ket-qua-cong-cu
echo Dang kiem tra Docker...
docker info >nul 2>&1
if errorlevel 1 (
  echo Docker chua chay. Mo Docker Desktop, doi no bat xong roi chay lai file nay.
  pause
  exit /b 1
)
echo Dang bat cac container (lan dau tai va build mat 10-20 phut)...
docker compose --profile streaming --profile app --profile bench up -d --build > ket-qua-cong-cu\khoi-dong.log 2>&1
if errorlevel 1 (
  type ket-qua-cong-cu\khoi-dong.log
  echo.
  echo LOI khi bat container. Xem loi o tren (thuong la cong 8081, 8085, 8090, 9200 dang bi ung dung khac chiem).
  pause
  exit /b 1
)
echo Doi cong cu san sang...
:wait
powershell -NoProfile -Command "try{Invoke-WebRequest -UseBasicParsing http://localhost:8090/api/defaults -TimeoutSec 3 | Out-Null; exit 0}catch{exit 1}"
if errorlevel 1 (
  timeout /t 3 >nul
  goto wait
)
echo San sang: http://localhost:8090
start "" http://localhost:8090
