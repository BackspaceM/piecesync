#!/bin/sh
# 以 root 启动：按 PUID/PGID 调整运行用户、修正数据目录属主，再降权执行主程序。
set -e

PUID="${PUID:-10001}"
PGID="${PGID:-10001}"

# 只接受纯数字，避免非法值让 usermod/groupmod 报错
case "$PUID" in ''|*[!0-9]*) PUID=10001 ;; esac
case "$PGID" in ''|*[!0-9]*) PGID=10001 ;; esac

CUR_UID=$(id -u piecesync)
CUR_GID=$(id -g piecesync)
if [ "$PGID" != "$CUR_GID" ]; then
  groupmod -o -g "$PGID" piecesync
fi
if [ "$PUID" != "$CUR_UID" ]; then
  usermod -o -u "$PUID" piecesync
fi

# named volume 首次创建属主是 root，这里改成本文用户后才能写 SQLite
chown -R "$PUID:$PGID" /data 2>/dev/null || true

echo "piecesync starting with PUID=$PUID PGID=$PGID"
exec su-exec "$PUID:$PGID" piecesync "$@"
