@echo off
chcp 65001 >nul
cd /d "%~dp0"

where python >nul 2>nul
if errorlevel 1 (
    echo Python not found in PATH. Install Python 3 and try again.
    pause
    exit /b 1
)

python -c "import aiohttp" >nul 2>nul
if errorlevel 1 (
    echo Installing aiohttp...
    python -m pip install aiohttp
)

if not exist "config.json" (
    echo config.json not found. Opening setup wizard...
    python discord_spamer.py --interactive
) else (
    if exist "messages.txt" (
        python discord_spamer.py --config config.json --messages-file messages.txt
    ) else (
        python discord_spamer.py --config config.json
    )
)
pause
