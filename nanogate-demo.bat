@echo off
chcp 65001 >nul
java -jar "%~dp0nanogate.jar" demo --port 8080
pause
