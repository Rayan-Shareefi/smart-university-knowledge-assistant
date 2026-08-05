@echo off
REM ===========================================================================
REM  The SUKA command, for Windows.
REM
REM      suka ask "How many credit hours is SWE 321?"
REM      suka status
REM      suka pipeline
REM
REM  Wraps suka.ps1 so it runs regardless of the machine's PowerShell execution
REM  policy, which is Restricted by default and blocks .ps1 files outright.
REM ===========================================================================

powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0suka.ps1" %*
exit /b %ERRORLEVEL%
