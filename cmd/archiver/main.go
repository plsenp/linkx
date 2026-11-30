// Command archiver 是冷数据的后台进程:把超出热窗口的消息搬进对象存储,
// 并消费客户端提交的冷读导出任务。
//
// 两件事放一个进程,因为它们的触发节奏不同但资源相同(同一个对象存储、
// 同一个 PG 池):归档是每天一次的批处理,导出是随时可能来的小任务。
// 分开部署的话,导出高峰期没法单独扩容,而归档进程大部分时间是闲的。
// 真需要拆的时候用 -mode 分别起两个进程,代码只有一份。
//
// 归档默认关闭(archive.enabled=false):这是要改数据位置的操作,应该在
// 存量库上显式开启并观察一轮,而不是部署完就自己动起来。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/archive"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
)

func main() {
	var (
		cfgPath string
		once    bool
		mode    string
	)
	flag.StringVar(&cfgPath, "config", "archiver.json", "配置文件路径")
	flag.BoolVar(&once, "once", false, "只跑一轮然后退出:默认跑归档,-mode=gc 跑一轮 GC")
	flag.StringVar(&mode, "mode", "all", "all | archive | export | gc")
	flag.Parse()

	if err := run(cfgPath, once, mode); err != nil {
		slog.Error("archiver stopped", "err", err)
		os.Exit(1)
	}
}

type config struct {
	PGDSN    string `json:"pg_dsn"`
	LogLevel string `json:"log_level"`
	Archive  struct {
		Enabled           bool               `json:"enabled"`
		HotWindow         appconfig.Duration `json:"hot_window"`
		Retention         appconfig.Duration `json:"retention"`
		Interval          appconfig.Duration `json:"interval"`
		BatchConvs        int                `json:"batch_convs"`
		ExportConcurrency int                `json:"export_concurrency"`
		// TokenTTL / ObjectTTL 是导出令牌与产物的有效期。core / ingress 那边
		// 建任务时用的是默认值;要改就两边一起改,否则会出现「archiver 认为
		// 昨天的产物已经过期,而服务端还在承诺 24 小时」。
		TokenTTL  appconfig.Duration `json:"token_ttl"`
		ObjectTTL appconfig.Duration `json:"object_ttl"`
		// ChunkRows 是归档时每次从热表读多少行,默认 5000。
		// 归档流式写临时文件,峰值内存 = 单块 + zstd 缓冲。
		ChunkRows int `json:"chunk_rows"`
		// MaxObjectBytes 是单个归档对象上限,默认 1GiB。超过则跳过该
		// conv-month 并告警,不拖垮整轮归档。
		MaxObjectBytes int64 `json:"max_object_bytes"`
		// MaxExportBytes 是单次导出产物上限,默认 256MiB。超限任务直接失败,
		// 客户端缩小范围后重建。
		MaxExportBytes int64 `json:"max_export_bytes"`
	} `json:"archive"`
	// GC 是对象与任务行的清理。默认开启 —— 它删的都是「已经过期」或
	// 「没有任何索引引用」的东西,不开只会让存储和任务表无限增长。
	GC struct {
		Enabled      *bool              `json:"enabled"`
		Interval     appconfig.Duration `json:"interval"`
		ReadyRowTTL  appconfig.Duration `json:"ready_row_ttl"`
		FailedRowTTL appconfig.Duration `json:"failed_row_ttl"`
		OrphanGrace  appconfig.Duration `json:"orphan_grace"`
		Batch        int                `json:"batch"`
	} `json:"gc"`
	ObjectStore struct {
		Endpoint  string `json:"endpoint"`
		Bucket    string `json:"bucket"`
		AccessKey string `json:"access_key"`
		SecretKey string `json:"secret_key"`
		Region    string `json:"region"`
		Secure    bool   `json:"secure"`
		Prefix    string `json:"prefix"`
	} `json:"object_store"`

	// Obs 是可观测性配置(日志/指标/trace)。
	Obs obs.Settings `json:"obs"`
}

func (c *config) setDefaults() error {
	if c.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	// 老配置里的 log_level 继续生效:obs 没显式配置时沿用。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	c.Obs.SetDefaults("linkx-archiver")
	if c.Archive.HotWindow <= 0 {
		c.Archive.HotWindow = appconfig.Duration(90 * 24 * time.Hour)
	}
	if c.Archive.Retention <= 0 {
		c.Archive.Retention = appconfig.Duration(5 * 365 * 24 * time.Hour)
	}
	if c.Archive.Interval <= 0 {
		c.Archive.Interval = appconfig.Duration(time.Hour)
	}
	if c.Archive.BatchConvs <= 0 {
		c.Archive.BatchConvs = 200
	}
	if c.Archive.ExportConcurrency <= 0 {
		c.Archive.ExportConcurrency = 4
	}
	if c.Archive.ChunkRows <= 0 {
		c.Archive.ChunkRows = 5000
	}
	if c.Archive.MaxObjectBytes <= 0 {
		c.Archive.MaxObjectBytes = 1 << 30
	}
	if c.Archive.MaxExportBytes <= 0 {
		c.Archive.MaxExportBytes = 256 << 20
	}
	if c.ObjectStore.Prefix == "" {
		c.ObjectStore.Prefix = "v1"
	}
	if c.GC.Interval <= 0 {
		c.GC.Interval = appconfig.Duration(24 * time.Hour)
	}
	return nil
}

// gcOn 用指针区分「没配」和「配了 false」:GC 应该默认开着,而 bool 的
// 零值会让忘记配的部署静默关掉它 —— 那正是「存储一直涨但没人发现」。
func (c *config) gcOn() bool {
	return c.GC.Enabled == nil || *c.GC.Enabled
}

func run(path string, once bool, mode string) error {
	var cfg config
	if err := appconfig.Load(path, &cfg); err != nil {
		return err
	}
	if err := cfg.setDefaults(); err != nil {
		return err
	}
	// mode 是枚举,非法值必须报错:原来非法 mode 三个循环都不启动,
	// 进程静默退出 0 —— 最难排查的一类部署问题。
	switch mode {
	case "all", "archive", "export", "gc":
	default:
		return fmt.Errorf("非法 -mode=%q(可选 all | archive | export | gc)", mode)
	}

	// 每个循环各自受自己的开关约束。但显式点名一个没开的循环是配置错误,
	// 不该静默地什么都不做 —— 那种「进程起来了、日志也正常、就是不干活」
	// 的部署最难排查。
	if mode == "archive" && !cfg.Archive.Enabled {
		return errors.New("archive.enabled=false:归档循环没有启动(只跑一轮用 -once)")
	}
	if mode == "gc" && !cfg.gcOn() {
		return errors.New("gc.enabled=false:GC 循环没有启动(只跑一轮用 -once -mode=gc)")
	}
	// 统一进程骨架:信号只在这里接一次,rootCtx 从它派生。
	// 常驻模式用 sigCtx 驱动 app.Group 的等待,once 模式也能被 Ctrl-C 打断。
	sigCtx, stop := app.NotifySignals()
	defer stop()
	rootCtx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	rt, log, err := app.InitObs(rootCtx, "linkx-archiver", cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	pool, err := app.OpenPG(rootCtx, cfg.PGDSN)
	if err != nil {
		return err
	}
	defer pool.Close()

	blob, err := archive.NewS3(rootCtx, archive.S3Config{
		Endpoint:  cfg.ObjectStore.Endpoint,
		Bucket:    cfg.ObjectStore.Bucket,
		AccessKey: cfg.ObjectStore.AccessKey,
		SecretKey: cfg.ObjectStore.SecretKey,
		Region:    cfg.ObjectStore.Region,
		Secure:    cfg.ObjectStore.Secure,
		Prefix:    cfg.ObjectStore.Prefix,
	})
	if err != nil {
		return err
	}

	acfg := archive.Config{
		HotWindow:         time.Duration(cfg.Archive.HotWindow),
		Retention:         time.Duration(cfg.Archive.Retention),
		BatchConvs:        cfg.Archive.BatchConvs,
		ExportConcurrency: cfg.Archive.ExportConcurrency,
		TokenTTL:          cfg.Archive.TokenTTL.Std(),
		ObjectTTL:         cfg.Archive.ObjectTTL.Std(),
		ChunkRows:         cfg.Archive.ChunkRows,
		MaxObjectBytes:    cfg.Archive.MaxObjectBytes,
		MaxExportBytes:    cfg.Archive.MaxExportBytes,
	}
	writer := archive.NewWriter(pool, blob, acfg, log)
	exporter := archive.NewExporter(pool, blob, conv.NewStore(pool), acfg, log)

	gcCfg := archive.GCConfig{
		ReadyRowTTL:  cfg.GC.ReadyRowTTL.Std(),
		FailedRowTTL: cfg.GC.FailedRowTTL.Std(),
		OrphanGrace:  cfg.GC.OrphanGrace.Std(),
		Batch:        cfg.GC.Batch,
	}
	collector := archive.NewCollector(pool, blob, gcCfg, log)

	if once {
		// -once 只跑一件事:一轮归档,或一轮 GC。它不处理导出任务 ——
		// 导出是常驻 worker 的活,跑一轮没有意义(任务还在排队,谁也消费不了)。
		switch mode {
		case "gc":
			st, err := collector.RunOnce(rootCtx)
			log.Info("GC 完成", "scanned", st.Scanned, "export_objects", st.ExportObjects,
				"export_rows", st.ExportRows, "orphans", st.OrphanObjects,
				"dangling", st.DanglingIndex, "err", err)
			return err
		case "export":
			return errors.New("-once 不支持 -mode=export:导出是常驻 worker 的活")
		default:
			st, err := writer.RunOnce(rootCtx)
			log.Info("归档完成", "months", st.Months, "convs", st.Convs, "rows", st.Rows,
				"bytes", st.Bytes, "objects", st.Objects, "skipped", st.Skipped,
				"purged", st.PurgedObjects, "err", err)
			return err
		}
	}

	// 三个循环各自在自己的 goroutine 里,互不等待:归档一轮可能跑几十分钟,
	// 导出任务和 GC 都不该被它堵住。计数与关停归一交给 app.Group ——
	// 手写的 wg + fail 曾把 SIGTERM 的 ctx.Err() 当成故障塞进 fail,
	// 正常关停变成 exit 1。
	g := app.NewGroup(3)
	if (mode == "all" || mode == "archive") && cfg.Archive.Enabled {
		g.Go("archive", func() error {
			return archiveLoop(rootCtx, writer, time.Duration(cfg.Archive.Interval), log)
		})
	} else if mode == "all" {
		log.Warn("archive.enabled=false:归档循环没有启动,只跑导出与 GC")
	}
	if mode == "all" || mode == "export" {
		g.Go("export", func() error { return exporter.Run(rootCtx, 2*time.Second) })
	}
	if (mode == "all" || mode == "gc") && cfg.gcOn() {
		g.Go("gc", func() error {
			return gcLoop(rootCtx, collector, time.Duration(cfg.GC.Interval), log)
		})
	}

	var runErr error
	r, ok := g.WaitFirst(sigCtx, nil)
	if !ok {
		log.Info("signal received, draining")
	} else if !app.IsShutdownErr(r.Err) {
		runErr = fmt.Errorf("subsystem %s exited: %w", r.Name, r.Err)
	}

	// 关停:取消根 ctx 让三个循环退出。循环返回的 ctx.Err() 属于正常关停,
	// 由 app.IsShutdownErr 归一 —— 这正是「SIGTERM 退出码 0」的实现。
	cancel()
	shutdownCtx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer scancel()
	if err := g.WaitRest(shutdownCtx); err != nil && runErr == nil {
		runErr = err
	}
	log.Info("archiver stopped")
	return runErr
}

func archiveLoop(ctx context.Context, w *archive.Writer, interval time.Duration, log *slog.Logger) error {
	for {
		st, err := w.RunOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Error("归档轮次失败", "err", err)
		} else if err == nil {
			log.Info("归档轮次完成", "months", st.Months, "convs", st.Convs, "rows", st.Rows,
				"objects", st.Objects, "skipped", st.Skipped, "purged", st.PurgedObjects)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

func gcLoop(ctx context.Context, c *archive.Collector, interval time.Duration, log *slog.Logger) error {
	for {
		// 统计由 RunOnce 自己打(有删除时才打,否则每轮一条空日志)。
		// 这里只负责把错误捞出来并维持节奏。
		if _, err := c.RunOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("GC 轮次失败", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
