#!/bin/sh
# 使用镜像内的 redis 用户运行；口令仅写入 tmpfs 配置，不放入进程命令参数。
set -eu
umask 077

REDIS_PASS="${REDISCLI_AUTH:-${REDIS_PWD:-}}"
: "${REDIS_PASS:?缺少 Redis 密码，请在仓库根目录 .env 中配置 REDIS_PWD}"
case "$REDIS_PASS" in
    *[!a-zA-Z0-9_-]*) echo "Redis 密码仅支持字母、数字、下划线和短横线" >&2; exit 1 ;;
esac
case "${REDIS_MAXMEMORY:-256mb}" in
    *[!a-zA-Z0-9]*) echo "Redis 内存配置格式不受支持" >&2; exit 1 ;;
esac

cat > /tmp/y-point-redis.conf <<EOF
bind 0.0.0.0
protected-mode yes
port 6379
daemonize no
logfile ""
dir /data
appendonly yes
appendfsync everysec
save ""
maxmemory ${REDIS_MAXMEMORY:-256mb}
maxmemory-policy noeviction
requirepass $REDIS_PASS
EOF

exec redis-server /tmp/y-point-redis.conf
