@echo off
rem GraphHarness one-click launcher (double-click friendly).
rem cd into this script's folder first, then call the .ps1 by a RELATIVE
rem path so no CJK path bytes are passed on the command line (that was the
rem cause of the earlier -File encoding corruption).
cd /d "%~dp0"
powershell -NoProfile -ExecutionPolicy Bypass -File ".\start-live.ps1" %*
pause
