@echo off
cd /d "%~dp0.."
echo Starting the V2 launcher at http://localhost:8091 ... close this window to stop it.
python v2\launcher\server.py
pause
