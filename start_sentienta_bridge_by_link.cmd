@echo off
rem Double-click to start the Bridge and connect it to Sentienta v3 by opening a link.
title Sentienta Bridge
call "%~dp0start_sentienta_bridge.cmd" --connect-by-link %*
echo.
echo The Bridge has stopped. Any message above says why.
pause
