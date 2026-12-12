#!/bin/sh
# PieceSync 无 systemd 环境的启动脚本（配合 cron @reboot 使用）
# 用法：chmod +x start.sh && ./start.sh
cd "$(dirname "$0")" || exit 1
PORT="${PORT:-10010}" DB_PATH="${DB_PATH:-$(pwd)/piecesync.db}" \
  TZ="${TZ:-Asia/Shanghai}" \
  nohup ./piecesync >> piecesync.log 2>&1 &
echo "piecesync started on :$PORT (log: $(pwd)/piecesync.log)"
