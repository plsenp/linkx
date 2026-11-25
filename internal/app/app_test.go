package app

import "testing"

// pgxpool 的默认上限是 max(4, NumCPU),对"每消息 1-2 次校验查询"的入口
// 进程偏低。OpenPG 必须显式抬到 defaultPGMaxConns,同时尊重 DSN 里的
// pool_max_conns —— 否则一次突发就会把校验查询排成几十毫秒,放大成
// Send 超时与断连。
func TestPGPoolConfig(t *testing.T) {
	const base = "postgres://u:p@127.0.0.1:5432/linkx?sslmode=disable"

	cfg, err := pgPoolConfig(base)
	if err != nil {
		t.Fatalf("pgPoolConfig: %v", err)
	}
	if cfg.MaxConns != defaultPGMaxConns {
		t.Fatalf("MaxConns = %d, want %d(未显式配置时的默认上限)", cfg.MaxConns, defaultPGMaxConns)
	}

	// DSN 显式配置时以运维为准(含关键字在其它 query 参数之间的情况)。
	cfg, err = pgPoolConfig(base + "&pool_max_conns=7")
	if err != nil {
		t.Fatalf("pgPoolConfig: %v", err)
	}
	if cfg.MaxConns != 7 {
		t.Fatalf("MaxConns = %d, want 7(DSN 覆盖)", cfg.MaxConns)
	}

	if _, err := pgPoolConfig("not a dsn"); err == nil {
		t.Fatal("非法 DSN 应报错")
	}
}
