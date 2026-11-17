package archive

import (
	"fmt"
	"hash/fnv"
	"strings"
	"time"
)

// Key 布局。所有 key 都是相对 <prefix> 的,前缀由 S3 client 统一加。
//
//	归档: <shard>/<conv_id>/<YYYY-MM>.<from_seq>-<to_seq>.jsonl.zst
//	导出: export/<shard>/<conv_id>/<task_id>.jsonl.gz
//
// 每会话每月一个归档对象,是一个刻意的选择:冷读永远是「一个会话的一个
// seq 段」,按月/按会话分开意味着一次导出只打开需要的对象。混合对象
// (所有人的同一个月放一起)会让每次冷读都扫别人的数据。
//
// shard 是 conv_id 的 fnv 前两位。SeaweedFS 的 filer 能扛平铺,但对象
// 上千万之后列目录和运维排查都会退化,两位前缀是零成本的保险。

// Month 把 Unix 毫秒对齐到 UTC 自然月的第一天。
//
// 用 UTC 而不是本地时区:服务器时区一变,封存月的边界就漂了,而已经写进
// 索引的 to_ts/from_ts 是按老边界算的 —— 同一个月会出现两个对象。
func Month(tsMillis int64) time.Time {
	t := time.UnixMilli(tsMillis).UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// MonthLabel 是对象 key 里的月份段。
func MonthLabel(m time.Time) string {
	return m.Format("2006-01")
}

// MonthRange 返回某个自然月的 [起, 止) Unix 毫秒。
func MonthRange(m time.Time) (from, to int64) {
	return m.UnixMilli(), m.AddDate(0, 1, 0).UnixMilli()
}

// ArchiveKey 拼一个归档对象的 key。
func ArchiveKey(convID string, month time.Time, fromSeq, toSeq int64) string {
	return fmt.Sprintf("%s/%s/%s.%d-%d.jsonl.zst",
		Shard(convID), safePath(convID), MonthLabel(month), fromSeq, toSeq)
}

// ExportKey 拼一个导出对象的 key。
func ExportKey(convID, taskID string) string {
	return fmt.Sprintf("export/%s/%s/%s.jsonl.gz", Shard(convID), safePath(convID), taskID)
}

// Shard 是 conv_id 的两字符前缀。
//
// fnv-1a 而不是 crypto:这里只需要打散,不需要抗碰撞 —— 撞了也只是两个
// 会话共享一个前缀目录,不影响正确性。
func Shard(convID string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(convID))
	return fmt.Sprintf("%02x", h.Sum32()&0xff)
}

// safePath 把 conv_id 里会破坏目录层级的字符换掉。
//
// conv_id 由 conv 包产生,格式是 "g:<数字>" 或 "p:<a>:<b>",不含斜杠;
// 这里的替换是防御,不是约定 —— 真出现斜杠时宁可在 key 里变形,也不要
// 让一个会话的对象散到别人的目录下。
func safePath(convID string) string {
	return strings.ReplaceAll(convID, "/", "_")
}
