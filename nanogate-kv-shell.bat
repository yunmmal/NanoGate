@echo off
chcp 65001 >nul
java -jar "%~dp0nanogate.jar" kv-shell --dir "%~dp0nanogate-data"
pause
