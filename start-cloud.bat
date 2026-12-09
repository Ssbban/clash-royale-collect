@echo off
setlocal
cd /d "%~dp0"
if exist data\cloud-machine.json (
  call "%~dp0join-cloud.bat" --connection-file "%~dp0data\cloud-machine.json" %*
) else (
  call "%~dp0join-cloud.bat" %*
)
exit /b %ERRORLEVEL%
