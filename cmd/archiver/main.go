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
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/archive"
	"github.com/plsenp/linkx/conv"
	appconfig "github.com/plsenp/linkx/internal/config"
)

func main() {
	var (
		cfgPath string
		once    bool
		mode    string
	)
	flag.StringVar(&cfgPath, "config", "archiver.json", "配置文件路径")
	flag.BoolVar(&once, "once", false, "只跑一轮归档然后退出(导出任务不处理)")
	flag.StringVar(&mode, "mode", "all", "all | archive | export")
	flag.Parse()

	if err := run(cfgPath, once, mode); err != nil {
		slog.Error("archiver stopped", "err", err)
		os.Exit(1)
	}
}

type config struct {
	PGDSN       string `json:"pg_dsn"`
	LogLevel    string `json:"log_level"`
	Archive     struct {
		Enabled           bool               `json:"enabled"`
		HotWindow         appconfig.Duration `json:"hot_window"`
		Retention         appconfig.Duration `json:"retention"`
		Interval          appconfig.Duration `json:"interval"`
		BatchConvs        int                `json:"batch_convs"`
		ExportConcurrency int                `json:"export_concurrency"`
	} `json:"archive"`
	ObjectStore struct {
		Endpoint  string `json:"endpoint"`
		Bucket    string `json:"bucket"`
		AccessKey string `json:"access_key"`
		SecretKey string `json:"secret_key"`
		Region    string `json:"region"`
		Secure    bool   `json:"secure"`
		Prefix    string `json:"prefix"`
	} `json:"object_store"`
}

func (c *config) setDefaults() error {
	if c.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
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
	if c.ObjectStore.Prefix == "" {
		c.ObjectStore.Prefix = "v1"
	}
	return nil
}

func run(path string, once bool, mode string) error {
	var cfg config
	if err := appconfig.Load(path, &cfg); err != nil {
		return err
	}
	if err := cfg.setDefaults(); err != nil {
		return err
	}
	// enabled 只约束归档循环。导出循环不受它影响 —— 一个部署完全可能
	// 「不自动归档,但要能响应客户端的冷读请求」,那是两个独立的能力。
	if !once && (mode == "all" || mode == "archive") && !cfg.Archive.Enabled {
		return errors.New("archive.enabled=false:归档循环没有启动(要单独跑一轮用 -once,只跑导出用 -mode=export)")
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: appconfig.ParseLevel(cfg.LogLevel)}))
	slog.SetDefault(log)

	rootCtx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	pool, err := pgxpool.New(rootCtx, cfg.PGDSN)
	if err != nil {
		return fmt.Errorf("pg: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(rootCtx); err != nil {
		return fmt.Errorf("pg ping: %w", err)
	}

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
	}
	writer := archive.NewWriter(pool, blob, acfg, log)
	exporter := archive.NewExporter(pool, blob, conv.NewStore(pool), acfg, log)

	if once {
		st, err := writer.RunOnce(rootCtx)
		log.Info("归档完成", "months", st.Months, "convs", st.Convs, "rows", st.Rows,
			"bytes", st.Bytes, "objects", st.Objects, "skipped", st.Skipped,
			"purged", st.PurgedObjects, "err", err)
		return err
	}

	// 两个循环各自在自己的 goroutine 里,互不等待:归档一轮可能跑几十分钟,
	// 导出任务不该被它堵住。
	var wg sync.WaitGroup
	fail := make(chan error, 2)
	if mode == "all" || mode == "archive" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := archiveLoop(rootCtx, writer, time.Duration(cfg.Archive.Interval), log); err != nil {
				fail <- err
			}
		}()
	}
	if mode == "all" || mode == "export" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := exporter.Run(rootCtx, 2*time.Second); err != nil && !errors.Is(err, context.Canceled) {
				fail <- err
			}
		}()
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case err := <-fail:
		cancel()
		<-done
		return err
	case <-done:
		return nil
	}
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
