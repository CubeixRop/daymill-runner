@echo off
setlocal
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" daymill.py --open
) else (
  python daymill.py --open
)
if errorlevel 1 pause
