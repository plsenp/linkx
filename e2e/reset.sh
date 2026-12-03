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
# Kafka 容器与 bootstrap 地址可覆盖:多 broker 验证用独立集群
# (kafka-cluster.yml),不复用默认的单 broker 容器。
KAFKA=${KAFKA_CONTAINER:-linkx-e2e-kafka-1}
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-localhost:29092}
# 副本因子:默认 1(单 broker e2e);多 broker 验证时设 3。
KAFKA_RF=${KAFKA_REPLICATION_FACTOR:-1}
WEED=linkx-e2e-seaweedfs-1
K=/opt/kafka/bin/kafka-topics.sh

if [ "$1" != "--keep" ]; then
  echo "== 停止服务 =="
  # authmock 也在列表里:它的吊销/过期状态在内存里,不重启的话上一轮
  # revoke 的 token 这轮还在生效,用例会在「干净的跑」里失败,且原因
  # 与被测代码毫无关系。
  killall -TERM core gateway ingress sequencer store pusher archiver authmock media 2>/dev/null || true
  sleep 3
fi

echo "== 重置 PG =="
# 表清单要和 migrations/ 保持同步:漏一张表,上一轮的数据会活到下一轮。
# 这里的 glob 是 migrations/*.sql(不是 000*.sql)—— 后者会漏掉 0010 之后
# 的迁移(conv_seq.partition、seq_evt_dedup、conv_outbox.seq),表现为
# 「表结构比代码旧」,报错却出现在业务查询里。
docker exec -i $PG psql -q -U postgres -d linkx -c \
  "DROP TABLE IF EXISTS conv, conv_member, user_ban, conv_outbox, conv_msg, conv_seq, seq_ckpt, seq_dedup_seg, seq_evt_dedup, conv_read, conv_msg_cold_index, conv_msg_cold_floor, conv_msg_cold_export, user_profile CASCADE"
for f in "$REPO"/migrations/*.sql; do
  docker exec -i $PG psql -q -U postgres -d linkx < "$f"
done

echo "== 清空对象存储 =="
# 归档对象与导出对象都要清:上一次跑留下的冷索引指向已被删的库,
# 不清的话 floor/索引的断言会看到上一轮的数据。
docker exec $WEED sh -c 'echo "s3.bucket.delete -name linkx-cold -purge" | weed shell -master=localhost:9333' >/dev/null 2>&1 || true
docker exec $WEED sh -c 'echo "s3.bucket.create -name linkx-cold" | weed shell -master=localhost:9333' >/dev/null 2>&1 || true

echo "== 重建 topic =="
for t in raw kafka-seq; do
  docker exec $KAFKA $K --bootstrap-server localhost:29092 --delete --topic $t >/dev/null 2>&1 || true
done
sleep 2
for t in raw kafka-seq; do
  docker exec $KAFKA $K --bootstrap-server localhost:29092 --create --topic $t \
    --partitions 64 --replication-factor "$KAFKA_RF" \
    --config message.timestamp.type=LogAppendTime \
    --config cleanup.policy=delete --config retention.ms=259200000 >/dev/null
done

echo "== TLS 证书 =="
# 网关在 e2e 里一律启用 TLS,所以证书是环境的一部分(不是测试数据,
# 不清也不重生成)。私钥不进 git,见 .gitignore。
./gencert.sh

echo "== 重置完成 =="
echo "形态 A(两个进程,各开一个终端):"
echo "  ./bin/core    -config core.json    # pusher 内嵌(revoke_window=2m)"
echo "  ./bin/gateway -config gateway.json"
echo "跑 ./bin/e2e -revoke 时,把 core/ingress 换成 *-revoke.json(revoke_window=5s),"
echo "或用 LINKX_REVOKE_WINDOW=2m 让超窗用例等满默认窗口。"
echo "形态 B(五个进程,各开一个终端):"
echo "  ./bin/ingress   -config ingress.json    # gateway 的 core_addr 指向这里"
echo "  ./bin/sequencer -config sequencer.json"
echo "  ./bin/store     -config store.json"
echo "  ./bin/pusher    -config pusher.json"
echo "  ./bin/gateway   -config gateway.json"
echo "然后跑 ./bin/e2e —— 两种形态用同一套断言"
