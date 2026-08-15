@echo off
title CCG-Chat Service Launcher
echo Starting all services, each in a new window...

:: %~dp0 代表脚本文件所在的目录，这样可以确保路径正确
set "BASE_PATH=%~dp0"

:: 启动 User 服务 (API 和 RPC)
start "user-web" cmd /k "cd /d "%BASE_PATH%apps\user\api" && go run user.go"
start "user-rpc" cmd /k "cd /d "%BASE_PATH%apps\user\rpc" && go run user.go"

:: 启动 IM 服务 (API, RPC, 和 WebSocket)
start "im-web" cmd /k "cd /d "%BASE_PATH%apps\im\api" && go run im.go"
start "im-rpc" cmd /k "cd /d "%BASE_PATH%apps\im\rpc" && go run im.go"
start "im-ws" cmd /k "cd /d "%BASE_PATH%apps\im\ws" && go run im.go"

:: 启动 Social 服务 (API 和 RPC)
start "social-web" cmd /k "cd /d "%BASE_PATH%apps\social\api" && go run social.go"
start "social-rpc" cmd /k "cd /d "%BASE_PATH%apps\social\rpc" && go run social.go"

:: 启动 Task 服务 (MQ)
start "mq" cmd /k "cd /d "%BASE_PATH%apps\task\mq" && go run task.go"

echo All startup commands have been executed. Check the new terminal windows for service status.