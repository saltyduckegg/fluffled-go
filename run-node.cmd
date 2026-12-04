@echo off
rem Starts the local router node at logon.
cd /d "%~dp0"
"%~dp0bin\noded.exe" -config "%~dp0tmp\node-live.json"
