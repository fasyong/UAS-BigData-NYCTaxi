@echo off
rem Klik dua kali untuk menjalankan jalur bonus Kafka + Cassandra. Log: logs\run_streaming.log
cd /d "%~dp0"
if not exist logs mkdir logs
set "GITBASH=%ProgramFiles%\Git\bin\bash.exe"
if not exist "%GITBASH%" set "GITBASH=%LOCALAPPDATA%\Programs\Git\bin\bash.exe"
"%GITBASH%" -c "bash run_streaming.sh 2>&1 | tee logs/run_streaming.log"
echo.
echo Selesai. Jendela ini boleh ditutup.
pause
