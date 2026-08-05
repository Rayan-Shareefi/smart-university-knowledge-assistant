@echo off
REM ===========================================================================
REM  Smart University Knowledge Assistant - one command to run everything.
REM
REM      Double-click this file, or from a terminal in this folder:
REM
REM          RUN
REM          RUN -Ask "What is the minimum attendance requirement?"
REM          RUN -Airflow
REM
REM  Why this file exists as well as RUN.ps1: Windows ships with PowerShell's
REM  execution policy set to Restricted, so `.\RUN.ps1` fails on a default
REM  machine with "running scripts is disabled on this system". A .cmd file is
REM  not subject to that policy, so this launches the PowerShell script with a
REM  bypass that applies to this one invocation only. Nothing about the
REM  machine's configuration is changed.
REM ===========================================================================

powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0RUN.ps1" %*
set EXITCODE=%ERRORLEVEL%

REM Hold the window open only when no arguments were given, which is what a
REM double-click from Explorer looks like. Otherwise the output would vanish
REM the instant the run ends. Batch cannot reliably tell a double-click from a
REM console invocation - PowerShell also launches this through `cmd /c` with
REM the full path - so the argument count is the usable signal.
if "%~1"=="" (
    echo.
    echo Press any key to close this window.
    pause > nul
)

exit /b %EXITCODE%
