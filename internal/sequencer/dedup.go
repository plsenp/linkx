package sequencer

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// dedupKey 是 (conv, sender, client_msg_id) 的 128 位摘要。
// 必须用稳定哈希:key 会持久化到 PG,不能用进程内随机种子的 maphash。
//
// 它与 EventKey 是同一个值的两个名字:内存去重表与持久去重表必须用同一套
// 推导,否则「内存命中、持久未命中」会在窗口边界上产生第二个 seq。
// 用类型别名而不是再定义一次结构,让编译器替我们保证两者永远无法漂移
// (原来两处都写 [16]byte,赋值处要显式 EventKey(k) 转换,真实同构靠约定)。
type dedupKey = EventKey

type dedupEntry struct {
	Key dedupKey
	Seq int64
	Ts  int64
}

const entrySize = 32 // key(16) | seq(8) | ts(8)

// makeKey 对三元组做长度前缀编码后取 sha256 前 16 字节。buf 供复用。
func makeKey(buf []byte, conv, sender, cmid string) (dedupKey, []byte) {
	buf = binary.AppendUvarint(buf, uint64(len(conv)))
	buf = append(buf, conv...)
	buf = binary.AppendUvarint(buf, uint64(len(sender)))
	buf = append(buf, sender...)
	buf = binary.AppendUvarint(buf, uint64(len(cmid)))
	buf = append(buf, cmid...)
	sum := sha256.Sum256(buf)
	var k dedupKey
	copy(k[:], sum[:16])
	return k, buf
}

func encodeEntries(es []dedupEntry) []byte {
	b := make([]byte, 0, len(es)*entrySize)
	for _, e := range es {
		b = append(b, e.Key[:]...)
		b = binary.BigEndian.AppendUint64(b, uint64(e.Seq))
		b = binary.BigEndian.AppendUint64(b, uint64(e.Ts))
	}
	return b
}

func decodeEntries(b []byte) ([]dedupEntry, error) {
	if len(b)%entrySize != 0 {
		return nil, fmt.Errorf("dedup segment length %d is not a multiple of %d", len(b), entrySize)
	}
	es := make([]dedupEntry, 0, len(b)/entrySize)
	for i := 0; i < len(b); i += entrySize {
		var e dedupEntry
		copy(e.Key[:], b[i:i+16])
		e.Seq = int64(binary.BigEndian.Uint64(b[i+16:]))
		e.Ts = int64(binary.BigEndian.Uint64(b[i+24:]))
		es = append(es, e)
	}
	return es, nil
}

// dedupVal 不含指针,map 的 bucket 不会被 GC 扫描。
type dedupVal struct {
	seq   int64
	ts    int64
	acked bool // 对应的 kafka-seq 记录是否已被确认
}

type dedupItem struct {
	key dedupKey
	ts  int64
}

// dedupTable 非并发安全,调用方持有 Worker.mu。
type dedupTable struct {
	m    map[dedupKey]dedupVal
	q    []dedupItem // 按 ts 单调不降的插入顺序,用于过期淘汰
	head int
}

func newDedupTable() *dedupTable {
	return &dedupTable{m: make(map[dedupKey]dedupVal)}
}

// get 的命中规则只依赖记录自身的时间戳:now - v.ts <= window。
// 这保证重放时同一条记录的命中结果与首次处理完全一致。
func (t *dedupTable) get(k dedupKey, now, window int64) (dedupVal, bool) {
	v, ok := t.m[k]
	if !ok || now-v.ts > window {
		return dedupVal{}, false
	}
	return v, true
}

func (t *dedupTable) put(k dedupKey, v dedupVal) {
	t.m[k] = v
	t.q = append(t.q, dedupItem{key: k, ts: v.ts})
}

func (t *dedupTable) markAcked(k dedupKey, seq int64) {
	if v, ok := t.m[k]; ok && v.seq == seq {
		v.acked = true
		t.m[k] = v
	}
}

// evict 删除 ts < before 的条目。before = 当前时间包络 - window,
// 因为时间包络单调不降,这些条目以后不可能再命中。
func (t *dedupTable) evict(before int64) {
	for t.head < len(t.q) && t.q[t.head].ts < before {
		it := t.q[t.head]
		if v, ok := t.m[it.key]; ok && v.ts == it.ts {
			delete(t.m, it.key)
		}
		t.head++
	}
	if t.head > 4096 && t.head*2 >= len(t.q) {
		n := copy(t.q, t.q[t.head:])
		t.q = t.q[:n]
		t.head = 0
	}
}
