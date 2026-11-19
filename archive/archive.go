// Package archive 把 conv_msg 里超出热窗口的行搬到对象存储,并按需导出冷数据。
//
// 两类工作共用同一个 BlobStore 与同一套 key 布局,但节奏完全不同:
//
//   - 归档(Writer)是后台批处理,每天跑,把「整个月都早于热窗口」的行搬走;
//   - 导出(Exporter)是用户触发的,按需把冷对象裁剪成一页,给客户端下载。
//
// 归档的正确性是「对象先写、PG 后提交」这条顺序(见 store/PARTITIONING.md 第 6 节):
// 反过来的话,崩溃会留下「索引指不到的对象」或「哪儿都没有的行」。
//
// 这个包不实现读路径。普通历史查询仍然是 store 的单表单语句;冷读走
// history 服务的导出 RPC,那个服务调用这里的 Exporter 与 Layout。
package archive

import "time"

// Config 是归档与导出的运行参数。
type Config struct {
	// HotWindow 是热表窗口。只有整个封存月都早于 now-HotWindow 才会归档。
	// 必须远大于 Kafka 保留期(默认 3 天),否则重放会在热表重新插入一份
	// 已经归档的行 —— 冷热两处重复,而且没有任何机制能发现。
	HotWindow time.Duration
	// Retention 是冷数据的保留期,从行的 ts 起算,不是归档时间。
	// 归档器停摆一周,从归档时间起算等于给那批数据悄悄续命一周。
	Retention time.Duration
	// BatchConvs 是单次归档在一个分区里最多处理多少个会话。跑不完下一轮接着。
	BatchConvs int
	// ExportConcurrency 是同时运行的导出任务数。
	ExportConcurrency int
	// TokenTTL 是导出下载令牌的有效期。零值用 1 小时。
	//
	// 它不需要长:过期后客户端调 RefreshExport 重签,而长时间有效的令牌
	// 一旦泄漏,窗口也长。
	TokenTTL time.Duration
	// ObjectTTL 是导出产物的有效期。零值用 24 小时。过了这个点 GC 删对象,
	// 任务行再留几天,让客户端看到「产物过期了,重建一个」而不是「任务消失」。
	ObjectTTL time.Duration
}

// DefaultConfig 是保守的默认值,生产要按对象存储吞吐调。
func DefaultConfig() Config {
	return Config{
		HotWindow:         90 * 24 * time.Hour,
		Retention:         5 * 365 * 24 * time.Hour,
		BatchConvs:        200,
		ExportConcurrency: 4,
	}
}
