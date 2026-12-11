@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo 启动汪汪队ETF跟踪器（修复版）...
start "" "http://127.0.0.1:8788/"
python server.py --port 8788
pause
