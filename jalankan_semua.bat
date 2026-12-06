@echo off
rem Klik dua kali untuk menjalankan seluruh pipeline lewat Git Bash. Log: logs\run_all.log
cd /d "%~dp0"
if not exist logs mkdir logs
set "GITBASH=%ProgramFiles%\Git\bin\bash.exe"
if not exist "%GITBASH%" set "GITBASH=%LOCALAPPDATA%\Programs\Git\bin\bash.exe"
set "MULAI=%~1"
if "%MULAI%"=="" if exist mulai_dari.txt set /p MULAI=<mulai_dari.txt
if "%MULAI%"=="" set "MULAI=0"
echo Menjalankan pipeline mulai langkah %MULAI% ... (log di logs\run_all.log)
"%GITBASH%" -c "bash run_all.sh %MULAI% 2>&1 | tee -a logs/run_all.log"
echo.
echo Selesai. Jendela ini boleh ditutup.
pause
