@echo off
cd /d "%~dp0"

set "PY="
where python >nul 2>&1 && set "PY=python"
if not defined PY ( where py >nul 2>&1 && set "PY=py" )
if not defined PY (
    echo [ERROR] Python not found.
    pause
    exit /b 1
)

"%PY%" -c "import bs4, patchright, httpx" >nul 2>&1
if errorlevel 1 (
    echo Installing packages...
    "%PY%" -m pip install -r requirements.txt
)

"%PY%" -X utf8 web_panel.py
if errorlevel 1 pause
