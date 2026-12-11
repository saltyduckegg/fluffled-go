@echo off
rem Starts the local Fluffle node at logon. The live task still uses the
rem pre-rename noded.exe until the new build is installed under that name.
rem The log is appended, never overwritten, so a restart keeps the record of
rem why the previous run ended; it moves aside once it passes 20 MiB.
cd /d "%~dp0"
set "FLUFFLE_BIN=%~dp0bin\fluffed.exe"
if not exist "%FLUFFLE_BIN%" set "FLUFFLE_BIN=%~dp0bin\noded.exe"
set "LOG=%~dp0tmp\node-run.log"
if exist "%LOG%" for %%A in ("%LOG%") do if %%~zA GTR 20971520 move /y "%LOG%" "%LOG%.old" > nul
"%FLUFFLE_BIN%" -config "%~dp0tmp\node-live.json" >> "%LOG%" 2>&1
