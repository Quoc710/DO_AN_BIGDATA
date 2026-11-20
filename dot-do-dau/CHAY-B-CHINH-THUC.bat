@echo off
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0tu-dong-B.ps1" -Phase chinh-thuc
pause
