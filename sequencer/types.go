// Package sequencer 是 sequencer 的核心:对单个 raw 分区做去重 + 会话内 seq 分配。
//
// 本包只依赖标准库。Kafka / PG / NATS 通过下面的接口注入,
// 因此崩溃重放、僵尸隔离等关键性质都可以用内存 fake 做单元测试。
package sequencer

import (
	"context"
	"errors"
)

// ErrFenced 表示 PG 中该分区的 epoch 已被更新的 owner 推进,本实例必须放弃该分区。
var ErrFenced = errors.New("sequencer: partition fenced by newer epoch")

// 记录头约定。raw 与 kafka-seq 的消费方(ingress / store / push)共用这些常量。
const (
	HdrSender      = "sender"  // raw:发送者 uid
	HdrClientMsgID = "cmid"    // raw:客户端消息 id
	HdrReply       = "reply"   // raw:NATS reply subject,可空
	HdrKind        = "kind"    // raw:消息种类,空=用户消息;sequencer 不解释它
	HdrSeq         = "seq"     // seq:8B 大端
	HdrTs          = "ts"      // seq:8B 大端,单调时间包络(ms)
	HdrRawOffset   = "raw_off" // seq:8B 大端,对应 raw offset
)

// RawRecord 是 raw topic 里一条已解析的记录。Key=conv_id。
type RawRecord struct {
	Offset      int64
	TsMillis    int64 // broker 的 LogAppendTime
	Conv        string
	Sender      string
	ClientMsgID string
	Reply       string
	Kind        string // 消息种类,空=用户消息。sequencer 不解释,只透传
	Body        []byte
}

// OutRecord 是要写入 kafka-seq 的记录。Partition 必须等于 raw 的分区号。
type OutRecord struct {
	Partition   int32
	Conv        string
	Seq         int64
	TsMillis    int64
	RawOffset   int64
	Sender      string
	ClientMsgID string
	Kind        string
	Body        []byte
}

type Status uint8

const (
	StatusOK Status = iota
	StatusInvalid
)

// Reply 是回给 ingress 的内容。
type Reply struct {
	Status    Status
	Seq       int64
	Duplicate bool
}

// Sink 异步写 kafka-seq。同一个 Worker 的调用顺序必须等于分区内的落盘顺序
// (幂等 producer + 单 client 满足)。done 可能在任意 goroutine 调用,
// 也可能在 Emit 返回之前同步调用。
type Sink interface {
	Emit(out OutRecord, done func(error))
}

// Replier 通过 NATS 回复 ingress。尽力而为,不在正确性路径上。subject 可能为空。
type Replier interface {
	Reply(subject string, r Reply)
}

// Claim 是接管分区时从 PG 得到的起点。
type Claim struct {
	Epoch     int64
	RawOffset int64
	RawTs     int64
}

type ConvSeq struct {
	ID   string
	Last int64
}

// Snapshot 是一个一致的检查点:它描述 RawOffset 处的完整状态,
// 并且 RawOffset 之前的所有输出都已经被 kafka-seq 确认。
type Snapshot struct {
	Partition   int32
	Epoch       int64
	RawOffset   int64
	RawTs       int64
	Convs       []ConvSeq // 自上次快照以来变化过的会话
	DedupSeg    []byte    // 自上次快照以来新增的去重条目(编码后),可空
	DedupMaxTs  int64
	PruneBefore int64 // 可以删除 max_ts 小于该值的旧去重段
}

type Store interface {
	// Claim 原子地 epoch++ 并返回检查点。必须在开始消费之前调用。
	Claim(ctx context.Context, partition int32) (Claim, error)
	// LoadConvSeq 返回已存在会话的 last_seq,不存在的会话不在结果里(视为 0)。
	LoadConvSeq(ctx context.Context, ids []string) (map[string]int64, error)
	// LoadDedupSegs 返回 max_ts >= sinceTs 的去重段,按 end_offset 升序。
	LoadDedupSegs(ctx context.Context, partition int32, sinceTs int64) ([][]byte, error)
	// Snapshot 在一个事务内:CAS 推进检查点(epoch 不符返回 ErrFenced)、
	// upsert conv_seq、写入去重段、清理旧段。
	Snapshot(ctx context.Context, s Snapshot) error
}
