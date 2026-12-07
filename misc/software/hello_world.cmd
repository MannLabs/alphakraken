@echo off
rem Starts hello_world.ps1: the runners start the `software` with cmd.exe, which does not execute a .ps1.
rem `exit /b` rather than `exit`, cf. run_dummy.cmd.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0hello_world.ps1" %*
exit /b %ERRORLEVEL%
