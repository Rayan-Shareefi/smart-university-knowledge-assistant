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
REM  No pause and no prompt here, deliberately.
REM
REM  An earlier version paused with "press any key to close this window", which
REM  left the terminal stuck: the run had finished but nothing could be typed.
REM  Replacing it with an interactive sub-shell was no better, because there is
REM  no reliable way in batch to tell a double-click from a normal invocation -
REM  PowerShell also launches a .cmd through `cmd /c` with the full path, so
REM  every check for the script's own name in %cmdcmdline% fires either way.
REM
REM  So this simply returns to whatever shell called it. Double-clicking still
REM  works, but the window closes at the end, which is why the README asks for
REM  it to be run from a terminal.
exit /b %EXITCODE%
