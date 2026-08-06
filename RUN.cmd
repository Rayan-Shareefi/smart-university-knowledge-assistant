@echo off
setlocal EnableExtensions
REM ===========================================================================
REM  Smart University Knowledge Assistant - the Windows entry point.
REM
REM      RUN                                     set up everything and run
REM      RUN --ask "What is the attendance rule?"  ask a question
REM      RUN --airflow                           open the Airflow web UI
REM      RUN --help                              all options
REM
REM  Or just double-click this file.
REM
REM  This is a thin wrapper. The actual work is in RUN.sh, which runs inside
REM  WSL, because Apache Airflow and the Kafka broker do not run on Windows.
REM  Keeping one implementation rather than a Windows copy and a Linux copy
REM  means the two can never drift apart.
REM
REM  A .cmd file is used rather than a .ps1 because Windows sets PowerShell's
REM  execution policy to Restricted by default, which refuses to run .ps1
REM  files at all. Batch files are not subject to that policy.
REM ===========================================================================

REM --- is WSL there at all? -------------------------------------------------
where wsl.exe >nul 2>&1
if errorlevel 1 goto :no_wsl

REM --- translate this folder's RUN.sh to a path WSL understands -------------
set "RUNSH="
for /f "usebackq delims=" %%i in (`wsl.exe -e wslpath -a "%~dp0RUN.sh" 2^>nul`) do set "RUNSH=%%i"
if not defined RUNSH goto :no_distro

REM --- hand every argument straight through to bash -------------------------
REM  Arguments are passed as separate argv entries rather than pasted into a
REM  command string, so a question containing spaces, apostrophes or a dollar
REM  sign arrives intact and is never re-parsed by a shell.
REM  Tells RUN.sh to print Windows-shaped commands in its closing summary,
REM  rather than the ./RUN.sh form that would not work from a Windows prompt.
set "WSLENV=SUKA_LAUNCHED_FROM_WINDOWS"
set "SUKA_LAUNCHED_FROM_WINDOWS=1"

wsl.exe -e bash "%RUNSH%" %*
set "EXITCODE=%ERRORLEVEL%"
goto :finish

REM ===========================================================================
:no_wsl
echo.
echo   WSL is not available on this machine.
echo.
echo   This project needs it. Apache Airflow, which the capstone requires,
echo   does not run on Windows - it imports POSIX-only modules - and neither
echo   does the Apache Kafka broker. WSL is a built-in Windows feature, not a
echo   third-party download.
echo.
echo   Install it by opening PowerShell AS ADMINISTRATOR and running:
echo.
echo       wsl --install -d Ubuntu
echo.
echo   then restart the computer and run this file again.
echo.
set "EXITCODE=1"
goto :finish

:no_distro
echo.
echo   WSL is installed but has no working Linux distribution, or it cannot
echo   see this folder.
echo.
echo   Install Ubuntu by opening PowerShell AS ADMINISTRATOR and running:
echo.
echo       wsl --install -d Ubuntu
echo.
echo   Also make sure this project sits on a local drive (C:, D: ...) rather
echo   than a network share.
echo.
set "EXITCODE=1"
goto :finish

REM ===========================================================================
:finish
REM  Was this started from Explorer rather than from a terminal that was
REM  already open? Explorer runs it as `cmd /c "...\RUN.cmd"`, so this script's
REM  own name appears in the command line that created this console. A terminal
REM  that was already open shows only `cmd.exe` there.
REM
REM  It matters because in the Explorer case the console disappears the instant
REM  this script returns, taking the whole run with it - which is exactly what
REM  happened after an earlier version removed its pause.
REM
REM  `timeout` is used rather than `pause` so it can never leave a terminal
REM  stuck: any key continues immediately, and it releases on its own anyway.
REM  Either way the full run is in logs\last-run.log.
echo %cmdcmdline% | find /i "%~nx0" >nul
if not errorlevel 1 (
    echo.
    echo   Full output of this run was saved to:
    echo       %~dp0logs\last-run.log
    echo.
    REM `timeout` refuses to run when stdin is redirected, which happens if the
    REM output is piped somewhere. Fall back to pause in that case.
    timeout /t 90 2>nul || pause
)

exit /b %EXITCODE%
