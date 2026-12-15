@echo off
cd /d "%~dp0..\.."
set LOG=v2\ket-qua\muc8\keo-runs2.txt
echo BAT DAU %date% %time% > %LOG%
docker start la-bench >> %LOG% 2>&1
docker cp v2\muc8\keo-runs.sh la-bench:/tmp/keo-runs.sh >> %LOG% 2>&1
docker exec la-bench sh /tmp/keo-runs.sh < nul >> %LOG% 2>&1
docker cp la-bench:/tmp/m8runs.tar v2\ket-qua\muc8\m8runs.tar >> %LOG% 2>&1
docker stop la-bench >> %LOG% 2>&1
echo KET_THUC %date% %time% >> %LOG%
exit
