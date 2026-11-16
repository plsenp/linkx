#!/bin/bash
# 重置环境:停服务 + 清库 + 重建 topic。
#
# 每次跑 e2e 前都要执行:conv_id 和 uid 是固定的,上一次跑留下的群成员关系
# 和消息会让下一次的断言失去意义。
#
# 重建 topic 不只是为了清数据:sequencer 的检查点存在 PG 里,清了库之后它会
# 从 raw offset 0 重新消费,旧的 raw 记录会被当成新消息重新分配 seq。
#
# 用法:
#   ./reset.sh            重置
#   ./reset.sh --keep     跳过 stop(服务不在本机跑时用)
set -e
cd "$(dirname "$0")"

REPO="$(cd .. && pwd)"
PG=linkx-e2e-pg-1
KAFKA=linkx-e2e-kafka-1
K=/opt/kafka/bin/kafka-topics.sh

if [ "$1" != "--keep" ]; then
  echo "== 停止服务 =="
  killall -TERM core gateway pusher 2>/dev/null || true
  sleep 3
fi

echo "== 重置 PG =="
docker exec -i $PG psql -q -U postgres -d linkx -c \
  "DROP TABLE IF EXISTS conv, conv_member, user_ban, conv_outbox, conv_msg, conv_seq, seq_ckpt, seq_dedup_seg CASCADE"
for f in "$REPO"/migrations/000*.sql; do
  docker exec -i $PG psql -q -U postgres -d linkx < "$f"
done

echo "== 重建 topic =="
for t in raw kafka-seq; do
  docker exec $KAFKA $K --bootstrap-server localhost:29092 --delete --topic $t >/dev/null 2>&1 || true
done
sleep 2
for t in raw kafka-seq; do
  docker exec $KAFKA $K --bootstrap-server localhost:29092 --create --topic $t \
    --partitions 64 --replication-factor 1 \
    --config message.timestamp.type=LogAppendTime \
    --config cleanup.policy=delete --config retention.ms=259200000 >/dev/null
done

echo "== 重置完成 =="
echo "接下来手动启动两个服务(它们必须长期驻留,不能挂在执行命令的子进程下):"
echo "  ./bin/core    -config core.json    # pusher 内嵌在 core 里"
echo "  ./bin/gateway -config gateway.json"
echo "然后跑 ./bin/e2e"
echo "想验证形态 B(推送独立进程):core.json 里 pusher.enabled 置 false,"
echo "再起 ./bin/pusher -config pusher.json"
