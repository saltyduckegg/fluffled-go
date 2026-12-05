@echo off
rem Starts the local Fluffle node at logon. The live task still uses the
rem pre-rename noded.exe until the new build is installed under that name.
cd /d "%~dp0"
set "FLUFFLE_BIN=%~dp0bin\fluffled.exe"
if not exist "%FLUFFLE_BIN%" set "FLUFFLE_BIN=%~dp0bin\noded.exe"
"%FLUFFLE_BIN%" -config "%~dp0tmp\node-live.json"
