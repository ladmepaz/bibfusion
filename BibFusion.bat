@echo off
rem Double-click this file to open the BibFusion window.
cd /d "%~dp0"
echo Opening BibFusion...
set "PY="
where py >nul 2>nul && set "PY=py"
if not defined PY where python >nul 2>nul && set "PY=python"
if not defined PY (
  echo Python is not installed. Get it from https://www.python.org/downloads/
  pause
  exit /b 1
)
%PY% run_bibfusion.py --detach
if errorlevel 1 pause
