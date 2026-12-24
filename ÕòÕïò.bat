@echo off
rem Parking Blacklist Monitor - launcher
rem First run (or broken environment): runs setup\install.ps1 to install a private
rem Python + packages under %LOCALAPPDATA%\ParkingMonitor, then starts the app.
rem Later runs: starts the app directly.
rem (This file is ASCII only on purpose, so cmd never mis-reads it.)
setlocal
cd /d "%~dp0"
title Parking Blacklist Monitor

set "PKM_PY=%LOCALAPPDATA%\ParkingMonitor\python-3.14.6"
set "PYTHONPATH="
set "PYTHONHOME="
set "PYTHONNOUSERSITE=1"

if not exist "%PKM_PY%\python.exe" goto setup
"%PKM_PY%\python.exe" -c "import bs4, patchright, httpx, cryptography, socksio" >nul 2>&1
if errorlevel 1 goto setup

set "PKM_RUN=%PKM_PY%\python.exe"
if exist "%PKM_PY%\pythonw.exe" set "PKM_RUN=%PKM_PY%\pythonw.exe"
start "" "%PKM_RUN%" -X utf8 web_panel.py --replace
exit /b 0

:setup
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0setup\install.ps1"
if errorlevel 1 goto failed
exit /b 0

:failed
echo.
echo   Setup did not finish. Details: logs\install.log
echo   Fix the problem, then double-click this file again.
pause
exit /b 1
