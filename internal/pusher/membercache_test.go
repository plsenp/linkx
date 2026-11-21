package pusher

// 成员缓存与 pusher 的接合点。缓存本身的行为在 conv 包里测,这里验的是
// 「什么时候失效」和「缓存切片有没有被下游改坏」。

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// invalidatingMembers 记录 Invalidate 调用,返回共享切片以便检查污染。
type invalidatingMembers struct {
	uids        []int64
	invalidated []string
}

func (f *invalidatingMembers) ActiveMembers(context.Context, string) ([]int64, error) {
	return f.uids, nil
}

func (f *invalidatingMembers) Invalidate(conv string) {
	f.invalidated = append(f.invalidated, conv)
}

func eventMsg(t *testing.T, typ convv1.ConvEventType, actor, target int64) seqmsg.Message {
	t.Helper()
	body, err := proto.Marshal(&convv1.ConvEvent{
		Type: typ, ConvId: "g:1", ActorUid: actor, TargetUid: target,
	})
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return seqmsg.Message{Conv: "g:1", Seq: 1, Kind: deliver.KindConvEvent, Body: body, Sender: actor}
}

// 会话事件到达 → 失效缓存 → 下一次算收件人必须重查。
func TestConvEventInvalidatesMembers(t *testing.T) {
	mem := &invalidatingMembers{uids: []int64{1, 2}, invalidated: nil}
	f := &Fanout{members: mem, cfg: Config{}, c: Counters{}}

	f.invalidateMembers(eventMsg(t, convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT, 2, 2))
	if len(mem.invalidated) != 1 || mem.invalidated[0] != "g:1" {
		t.Fatalf("invalidated = %v", mem.invalidated)
	}
}

// 用户消息不该失效:那是热路径上每一条消息都要跑的分支。
func TestUserMessageDoesNotInvalidate(t *testing.T) {
	mem := &invalidatingMembers{uids: []int64{1, 2}}
	f := &Fanout{members: mem, cfg: Config{}, c: Counters{}}

	f.invalidateMembers(seqmsg.Message{Conv: "g:1", Seq: 1, Kind: ""})
	if len(mem.invalidated) != 0 {
		t.Fatalf("用户消息不该失效缓存,得到 %v", mem.invalidated)
	}
}

// 直连数据库的实现没有 Invalidate 方法,不该 panic、也不该要求它实现。
func TestInvalidateIsOptional(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1}}}
	f := &Fanout{members: mem, cfg: Config{}, c: Counters{}}

	f.invalidateMembers(eventMsg(t, convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, 1, 2))
}

// recipients 的 base 可能是缓存的内部切片。
//
// 直接 append 不会改坏缓存返回的内容(slice 的 len 存在切片头里,append
// 返回的是新切片),但会把新 uid 写进那段共用的底层数组 —— 缓存里那条
// 记录的 cap 被用掉了。今天看不出问题,是因为缓存从不在这段数组上再
// append;这个前提没有任何东西保证它明天还成立。
func TestRecipientsDoesNotMutateCacheSlice(t *testing.T) {
	// 容量必须大于长度:否则 append 会另分配,污染就复现不出来 ——
	// 而真实的缓存切片来自 sqlc 的累积 append,cap 通常大于 len。
	shared := make([]int64, 2, 8)
	shared[0], shared[1] = 1, 2
	mem := &invalidatingMembers{uids: shared}
	f := &Fanout{members: mem, cfg: Config{}, c: Counters{}}

	got, err := f.recipients(context.Background(),
		eventMsg(t, convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, 1, 99))
	if err != nil {
		t.Fatalf("recipients: %v", err)
	}
	if len(got) != 3 { // 1, 2 + 当事人 99
		t.Fatalf("recipients = %v", got)
	}
	// 检查底层数组,不是切片头:append 会让 len 变长但原变量的 len 不变,
	// 只看 shared 是看不到污染的。缓存里的切片 len 不变所以「看起来没事」,
	// 但那段内存已经被写脏 —— 下次同一底层数组上 append 就会读到脏值。
	full := shared[:cap(shared)]
	if full[2] != 0 {
		t.Fatalf("写进了缓存切片的底层数组: %v", full)
	}
}

// 普通消息走零分配路径,同样不能写坏缓存切片。
func TestUserMessageKeepsCacheSliceIntact(t *testing.T) {
	shared := []int64{1, 2}
	mem := &invalidatingMembers{uids: shared}
	f := &Fanout{members: mem, cfg: Config{}, c: Counters{}}

	got, err := f.recipients(context.Background(), seqmsg.Message{Conv: "g:1", Seq: 1})
	if err != nil {
		t.Fatalf("recipients: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("recipients = %v", got)
	}
	if len(shared) != 2 {
		t.Fatalf("缓存切片被改坏了: %v", shared)
	}
}
