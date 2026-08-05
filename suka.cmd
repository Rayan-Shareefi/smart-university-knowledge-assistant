@echo off
setlocal EnableExtensions
REM ===========================================================================
REM  The SUKA command, for Windows.
REM
REM      suka ask "How many credit hours is SWE 321?"
REM      suka status
REM      suka history silver
REM      suka --help
REM
REM  A thin wrapper around scripts/suka, which runs inside WSL. See RUN.cmd for
REM  why the pipeline lives there and why this is a .cmd rather than a .ps1.
REM ===========================================================================

where wsl.exe >nul 2>&1
if errorlevel 1 (
    echo   WSL is not available. Run RUN.cmd for the full explanation.
    exit /b 1
)

set "SUKA="
for /f "usebackq delims=" %%i in (`wsl.exe -e wslpath -a "%~dp0scripts\suka" 2^>nul`) do set "SUKA=%%i"
if not defined SUKA (
    echo   WSL cannot see this folder. Run RUN.cmd for the full explanation.
    exit /b 1
)

REM Arguments pass through as separate argv entries, so a question containing
REM spaces or an apostrophe survives intact.
wsl.exe -e bash "%SUKA%" %*
exit /b %ERRORLEVEL%
