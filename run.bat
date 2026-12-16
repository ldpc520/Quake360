@echo off
chcp 65001 >nul
cd /d %~dp0
if not exist venv\Scripts\python.exe (
    echo 首次运行，正在创建虚拟环境并安装依赖...
    python -m venv venv
    call venv\Scripts\pip install -r requirements.txt
)
echo 启动组播IP监控系统 (http://127.0.0.1:6605) ...
call venv\Scripts\python.exe app.py
pause
