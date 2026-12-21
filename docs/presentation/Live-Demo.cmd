@echo off
setlocal
cd /d "%~dp0" || exit /b 1
if /i "%~1"=="--offline" (
    start "" "Final\Offline-demo.html"
    exit /b 0
)
if exist "..\..\.venv\Scripts\python.exe" (
    "..\..\.venv\Scripts\python.exe" -E -s -B LiveDemo.py %*
) else (
    where py.exe >nul 2>&1
    if errorlevel 1 (
        python -E -s -B LiveDemo.py %*
    ) else (
        py -3 -E -s -B LiveDemo.py %*
    )
)
if errorlevel 1 (
    echo If needed, open Final\Offline-demo.html for the offline presentation.
    if "%~1"=="" pause
    exit /b 1
)
