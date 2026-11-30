#!/bin/bash

APP_NAME="ESOP"
JAR_PATH="/opt/esop/ESOP.jar"
PID_FILE="/opt/esop/esop.pid"
JAVA_OPTS="-Xms256m -Xmx512m -Dfile.encoding=UTF-8"

# 从命令名推断操作（支持软链接：esopstart → start）
ACTION=$(basename "$0" | sed 's/^esop//')

# 如果无参数且 $0 不是标准名称（esop.sh），用推断的动作
if [ -z "$1" ] && [ "$ACTION" != "esop.sh" ] && [ -n "$ACTION" ]; then
    set -- "$ACTION"
fi

# 提取所有匹配的 PID（允许多实例）
get_pids() {
    ps -ef | grep "$JAR_PATH" | grep -v grep | awk '{print $2}'
}

start() {
    local existing_pids
    existing_pids=$(get_pids)
    if [ -n "$existing_pids" ]; then
        echo "$APP_NAME is already running (PIDs: $(echo $existing_pids | tr '\n' ' '))"
        echo "$existing_pids" > "$PID_FILE"
        exit 1
    fi

    echo "Starting $APP_NAME..."
    nohup java $JAVA_OPTS -jar $JAR_PATH > /dev/null 2>&1 &
    local new_pid=$!
    echo $new_pid > "$PID_FILE"
    echo "$APP_NAME started (PID=$new_pid)"
}

stop() {
    local pids
    pids=$(get_pids)
    if [ -z "$pids" ]; then
        echo "$APP_NAME is not running"
        rm -f "$PID_FILE"
        exit 0  # 不返回非0，保证 restart 能继续 start
    fi

    echo "Stopping $APP_NAME (PIDs: $(echo $pids | tr '\n' ' '))..."

    # 第一步：SIGTERM（允许 JVM ShutdownHook 执行，释放数据库连接）
    echo "$pids" | while read pid; do
        kill -15 "$pid" 2>/dev/null
    done

    # 等待 5 秒让进程自己关闭（释放连接池）
    local waited=0
    while [ $waited -lt 5 ]; do
        pids=$(get_pids)
        [ -z "$pids" ] && break
        sleep 1
        waited=$((waited + 1))
    done

    # 第二步：如果还有残留，SIGKILL 强杀
    pids=$(get_pids)
    if [ -n "$pids" ]; then
        echo "Graceful shutdown timed out, force killing..."
        echo "$pids" | while read pid; do
            kill -9 "$pid" 2>/dev/null
        done
        sleep 1
    fi

    # 最终确认
    pids=$(get_pids)
    if [ -n "$pids" ]; then
        echo "ERROR: Failed to kill all $APP_NAME processes!"
        exit 1
    fi

    rm -f "$PID_FILE"
    echo "$APP_NAME stopped — all database connections released"
}

kill_app() {
    local pids
    pids=$(get_pids)
    if [ -z "$pids" ]; then
        echo "$APP_NAME not running"
        exit 0
    fi

    echo "Force killing all $APP_NAME instances..."
    echo "$pids" | while read pid; do
        kill -9 "$pid" 2>/dev/null
    done
    sleep 1

    pids=$(get_pids)
    if [ -n "$pids" ]; then
        echo "ERROR: Some processes still alive"
        exit 1
    fi

    rm -f "$PID_FILE"
    echo "All $APP_NAME processes killed (数据库连接可能未正常释放，建议用 stop)"
    echo "检查残留连接: ss -tn | grep 1521"
}

status() {
    local pids
    pids=$(get_pids)
    if [ -n "$pids" ]; then
        echo "$APP_NAME is running (PIDs: $(echo $pids | tr '\n' ' '))"
    elif [ -f "$PID_FILE" ]; then
        echo "$APP_NAME not running but PID file exists"
        rm -f "$PID_FILE"
    else
        echo "$APP_NAME is not running"
    fi
}

case "$1" in
    start)   start ;;
    stop)    stop ;;
    restart) stop && start ;;
    status)  status ;;
    kill)    kill_app ;;
    *)
        echo "Usage: $0 {start|stop|restart|status|kill}"
        echo ""
        echo "Or use symlinks:"
        echo "  sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopstart"
        echo "  sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopstop"
        echo "  sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopkill"
        echo "  sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopstatus"
        echo "  sudo ln -s /opt/esop/esop.sh /usr/local/bin/esoprestart"
        echo "  sudo chmod 755 /opt/esop/esop.sh"
        ;;
esac
