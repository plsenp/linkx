// Package sequencer 是 sequencer 的核心:对单个 raw 分区做去重 + 会话内 seq 分配。
//
// 本包只依赖标准库与零依赖的 internal/kafkawire。Kafka / PG / NATS 通过下面的接口注入,
// 因此崩溃重放、僵尸隔离等关键性质都可以用内存 fake 做单元测试。
package sequencer

import (
	"context"
	"errors"

	"github.com/plsenp/linkx/internal/kafkawire"
)

// ErrFenced 表示 PG 中该分区的 epoch 已被更新的 owner 推进,本实例必须放弃该分区。
var ErrFenced = errors.New("sequencer: partition fenced by newer epoch")

// ErrConvSeqConflict 表示快照发现同一个会话的 seq 被**另一个分区**写过。
//
// 这不该发生:同一个 conv 的 raw 记录只可能落在同一个分区。出现它说明
// 「一个 conv → 一个分区」这条不变量已被破坏 —— 改了分区数、换了 partitioner、
// 或有人手工重建了 topic。此时本实例的内存状态与库里的真实状态已经分叉,
// 继续跑只会产生第二套 seq(重复 seq = 消息身份冲突,下游去重会静默吞掉一条)。
//
// 所以它和 ErrFenced 同一档:不是可重试的 PG 抖动,而是必须放弃分区的致命错误。
var ErrConvSeqConflict = errors.New("sequencer: conv_seq written by another partition")

// 记录头约定定义在 internal/kafkawire(线上契约,生产/消费两侧共用)。
// 这里保留别名,让定序引擎内部的既有调用点不必改 import;新代码应当直接
// 引用 kafkawire,避免"契约"再次被某个实现包独占。
const (
	HdrSender      = kafkawire.HdrSender
	HdrClientMsgID = kafkawire.HdrClientMsgID
	HdrReply       = kafkawire.HdrReply
	HdrKind        = kafkawire.HdrKind
	HdrSeq         = kafkawire.HdrSeq
	HdrTs          = kafkawire.HdrTs
	HdrRawOffset   = kafkawire.HdrRawOffset
	HdrDevice      = kafkawire.HdrDevice
	HdrTraceParent = kafkawire.HdrTraceParent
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
	Device      string // 发送端设备标识,只透传(不参与定序)
	// TraceParent 是 W3C traceparent,异步链路追踪(OB-01):ingress 注入、
	// sequencer 原样带到 kafka-seq,store/pusher 恢复后能看到整条链。
	TraceParent string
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
	Device      string
	TraceParent string
	Body        []byte
}

type Status uint8

const (
	StatusOK Status = iota
	StatusInvalid
)

// BatchBytes 估算一批 raw 记录的 body 字节数。
// 队列按字节限流用它作为「这一批会占多少内存」的近似。
func BatchBytes(batch []RawRecord) int64 {
	var n int64
	for i := range batch {
		n += int64(len(batch[i].Body))
	}
	return n
}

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

// EventKey 是非用户记录(kind != "")的持久去重键:sha256(conv,sender,cmid) 前 16 字节。
//
// 与内存去重表用同一个推导,所以「内存窗口」和「持久映射」不会出现两套键。
type EventKey [16]byte

// EventDedup 是一条「已分配过 seq 的非用户记录」的持久映射。
//
// 它解决的是 outbox 的无界重试:内存去重只保留一个时间窗(默认 5 分钟),
// 而一条投递成功但没被标记 sent 的事件可能几分钟后才重投;没有这张表,
// 重投会拿到第二个 seq,时间线里出现两条同样的事件。
type EventDedup struct {
	Key EventKey
	Seq int64
	Ts  int64 // 分配时的时间包络,用于按保留期清理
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

	// EventDedup 是自上次快照以来新分配 seq 的非用户记录,写入持久去重表。
	EventDedup []EventDedup
	// EvtPruneBefore 是持久去重表的保留期下界:allocated_ts 小于它的行可以删。
	EvtPruneBefore int64
}

type Store interface {
	// Claim 原子地 epoch++ 并返回检查点。必须在开始消费之前调用。
	Claim(ctx context.Context, partition int32) (Claim, error)
	// LoadConvSeq 返回已存在会话的 last_seq,不存在的会话不在结果里(视为 0)。
	LoadConvSeq(ctx context.Context, ids []string) (map[string]int64, error)
	// LoadDedupSegs 返回 max_ts >= sinceTs 的去重段,按 end_offset 升序。
	LoadDedupSegs(ctx context.Context, partition int32, sinceTs int64) ([][]byte, error)
	// LoadEventDedup 批量查非用户记录的持久去重键;缺失的键不在结果里。
	LoadEventDedup(ctx context.Context, keys []EventKey) (map[EventKey]int64, error)
	// Snapshot 在一个事务内:CAS 推进检查点(epoch 不符返回 ErrFenced)、
	// upsert conv_seq、写入去重段、清理旧段。
	Snapshot(ctx context.Context, s Snapshot) error
}
