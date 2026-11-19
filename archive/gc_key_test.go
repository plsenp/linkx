package archive

import (
	"testing"
)

// isArchiveKey 是 GC 唯一的护栏:判错一次就是删掉不该删的东西。
// 所以它单独测,而且用表驱动把「像但不是」的形状都列出来。
func TestIsArchiveKey(t *testing.T) {
	yes := []string{
		"a1/g:123/2026-08.1-500.jsonl.zst",
		"ff/p:1001:1002/2025-12.100000-999999.jsonl.zst",
		"00/g:e2e-arc/2026-01.1-1.jsonl.zst",
	}
	for _, k := range yes {
		if !isArchiveKey(k) {
			t.Errorf("%q 应当被认作归档对象", k)
		}
	}

	no := []string{
		// 导出对象。同一个 bucket,由任务行管理,不能按列目录删。
		"export/a1/g:123/abc.jsonl.gz",
		// 段数不对
		"a1/g:123/2026-08.1-500.jsonl.zst/extra",
		"a1/2026-08.1-500.jsonl.zst",
		"2026-08.1-500.jsonl.zst",
		// shard 不是两位十六进制
		"zz/g:123/2026-08.1-500.jsonl.zst",
		"a/g:123/2026-08.1-500.jsonl.zst",
		"export/g:123/2026-08.1-500.jsonl.zst",
		// 后缀不对(压缩算法或类型不同)
		"a1/g:123/2026-08.1-500.jsonl",
		"a1/g:123/2026-08.1-500.zst",
		"a1/g:123/2026-08.1-500.jsonl.zstd",
		// 月份形状不对
		"a1/g:123/2026-8.1-500.jsonl.zst",
		"a1/g:123/2026-08-01.1-500.jsonl.zst",
		"a1/g:123/20260-08.1-500.jsonl.zst",
		"a1/g:123/xxxx-08.1-500.jsonl.zst",
		// seq 段不是数字 / 缺一半
		"a1/g:123/2026-08.a-b.jsonl.zst",
		"a1/g:123/2026-08.1-.jsonl.zst",
		"a1/g:123/2026-08.-1.jsonl.zst",
		"a1/g:123/2026-08.1-2-3.jsonl.zst",
		// 空 key
		"",
	}
	for _, k := range no {
		if isArchiveKey(k) {
			t.Errorf("%q 不该被认作归档对象", k)
		}
	}
}

// 导出对象的形状。它和归档对象一样是「我们写的」,所以孤儿要回收;
// 但它的引用在任务表而不是索引表,判错会把正在做的导出删掉。
func TestIsExportKey(t *testing.T) {
	yes := []string{
		"export/a1/g:123/0123456789abcdef.jsonl.gz",
		"export/ff/p:1001:1002/deadbeef.jsonl.gz",
	}
	for _, k := range yes {
		if !isExportKey(k) {
			t.Errorf("%q 应当被认作导出对象", k)
		}
	}

	no := []string{
		// 归档对象
		"a1/g:123/2026-08.1-500.jsonl.zst",
		// 段数不对
		"export/a1/g:123/abc.jsonl.gz/extra",
		"export/g:123/abc.jsonl.gz",
		"a1/g:123/abc.jsonl.gz",
		// 前缀不精确匹配
		"exports/a1/g:123/abc.jsonl.gz",
		"export/a1/g:123/abc.jsonl.zst",
		// shard 不是两位十六进制
		"export/zz/g:123/abc.jsonl.gz",
		"export/export/g:123/abc.jsonl.gz",
		// 没有 task_id
		"export/a1/g:123/.jsonl.gz",
		"",
	}
	for _, k := range no {
		if isExportKey(k) {
			t.Errorf("%q 不该被认作导出对象", k)
		}
	}
}
