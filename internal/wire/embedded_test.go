package wire

import (
	"context"
	"testing"

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/pusher"
)

type unusedMembers struct{}

func (unusedMembers) ActiveMembers(_ context.Context, _ string) ([]int64, error) { return nil, nil }

// pusher 装配的前置校验必须发生在任何网络连接之前:配置缺项时应当是一个
// 能看懂的启动错误,而不是"连了 redis 之后才发现没有成员来源"。
func TestNewPusherValidatesConfig(t *testing.T) {
	base := PusherConfig{
		Brokers: []string{"127.0.0.1:1"},
		Topic:   "kafka-seq",
		Group:   "linkx-pusher",
		Redis:   Redis{Addr: "127.0.0.1:1"},
		Members: unusedMembers{},
		Fanout:  pusher.Config{},
		NATSURL: "nats://127.0.0.1:1",
	}
	cases := []struct {
		name string
		mut  func(*PusherConfig)
	}{
		{"无 brokers", func(c *PusherConfig) { c.Brokers = nil }},
		{"无消费组", func(c *PusherConfig) { c.Group = "" }},
		{"无成员来源", func(c *PusherConfig) { c.Members = nil }},
		{"无 redis", func(c *PusherConfig) { c.Redis.Addr = "" }},
		{"无 nats", func(c *PusherConfig) { c.NATSURL = "" }},
	}
	for _, c := range cases {
		cfg := base
		c.mut(&cfg)
		if _, err := NewPusher(cfg); err == nil {
			t.Errorf("%s: NewPusher 应返回配置错误", c.name)
		}
	}
}

// store 消费者装配必须拒绝空 Store(否则第一条消息就 panic)。
func TestNewStoreConsumerRequiresStore(t *testing.T) {
	if _, err := NewStoreConsumer(StoreConsumerConfig{Brokers: []string{"127.0.0.1:1"}, Group: "g"}); err == nil {
		t.Fatal("缺 Store 应报错")
	}
}

// 确认接口类型可用(编译期)。
var _ conv.MemberSource = unusedMembers{}
