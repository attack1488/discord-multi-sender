@echo off
chcp 65001 >nul
cd /d "%~dp0"

where python >nul 2>nul
if errorlevel 1 (
    echo Python not found in PATH. Install Python 3 and try again.
    pause
    exit /b 1
)

python -c "import aiohttp, customtkinter" >nul 2>nul
if errorlevel 1 (
    echo Installing dependencies...
    python -m pip install aiohttp customtkinter
)

set "PYW="
for /f "delims=" %%i in ('python -c "import os,sys; print(os.path.join(os.path.dirname(sys.executable), 'pythonw.exe'))"') do set "PYW=%%i"
if exist "%PYW%" (
    start "" "%PYW%" "%~dp0discord_gui.py"
) else (
    start "" python "%~dp0discord_gui.py"
)
