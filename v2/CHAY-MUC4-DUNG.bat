@echo off
cd /d "%~dp0.."
set OUT=v2\ket-qua\muc4
mkdir %OUT% 2> nul
echo %time% build image Connect > %OUT%\build-connect.txt
docker build -t la-connect-img v2\b2 >> %OUT%\build-connect.txt 2>&1
echo %time% XONG, ma thoat %errorlevel% >> %OUT%\build-connect.txt
exit
