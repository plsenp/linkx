// Package read 实现 ReadService:已读位置与会话列表。
//
// 它和 history 是两件事,所以是两个服务:
//
//	history 读的是"发生过什么"(只增、不可改、要归档 5 年)
//	read    读的是"我读到哪了"(每天改几十次、只有最新值有意义)
//
// 把已读放进消息流的具体代价:一条已读会产生一条消息,一个 1 万人的群
// 每条消息都要 1 万条已读记录 —— 那不是在记录状态,是在制造流量。所以
// 它不占 seq、不进 kafka-seq、不进归档。
//
// 三个已经定下、在这里没有实现的取舍(docs/business.md 第 9 节):
//
//  1. **群聊不显示已读人数。** 一条消息在万人群里可能有 1 万人读了,
//     那是"每条消息一个 bitmap"级别的成本,而用户能感知的信息只有
//     "有人读了"。GetReads 有 uid 数量上限,不是为这个用途设计的。
//  2. **已读回执不实时推送。** 客户端进会话时拉一次(GetReads),发完
//     消息后按需再拉。走推送要多一个 kafka topic + pusher 的一条旁路,
//     而"对方已读"晚两秒没有任何人能感知到。
//  3. **会话列表只有群。** 单聊没有"加入"这个动作,服务端没有一张
//     "我有哪些单聊"的表。客户端的单聊列表来自本地记录。
package read

// MaxQueryUIDs 是 GetReads 一次能查的 uid 上限。
//
// 它不是性能限制(PG 查 200 个整数是微秒级),而是用途限制:这个接口
// 是给"单聊看对方已读"设计的,查两个。允许一次查一万个,就会有人拿它
// 去做群已读,而那条路我们不打算支持(见包注释第 1 条)。
const MaxQueryUIDs = 200

// State 是某个用户在某个会话里的已读位置。
type State struct {
	Conv      string
	UID       int64
	LastSeq   int64
	UpdatedTS int64
}

// Dialog 是会话列表的一行。
//
// Name/Avatar/MemberCount/OwnerUID 是群资料,由 ListDialogs 的一次 join
// 带出来(conv.name/avatar + 成员聚合),客户端不必再为每个会话拉一次群资料。
// 单聊不在列表里(见包注释第 3 条),所以这些字段对它无意义。
type Dialog struct {
	Conv        string
	Name        string
	Avatar      string
	MemberCount int32
	OwnerUID    int64
	LastSeq     int64
	LastReadSeq int64
	Unread      int64
}
