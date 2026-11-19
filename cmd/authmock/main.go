// Command authmock 是认证服务的**参考实现**,只用于 e2e 与本地联调。
//
// 生产环境的认证服务是独立系统(linkx 不签发/不续期/不吊销 token);这个进程
// 存在的意义有两个:让 e2e 能验证网关侧的完整链路(缓存命中、单飞、错误
// 映射、吊销后的拒绝),以及给认证服务的实现方一个可直接对照的契约样例。
//
// 它提供了两类测试钩子(HTTP 管理端口):
//
//	POST /revoke  {"token": "..."}           吊销,之后 Verify 返回 UNAUTHENTICATED
//	POST /expire  {"token": "...", "in": 1}  把过期时间改成 now+N 秒
//
// 用它们可以在不重启进程的情况下,验证「吊销后新连接被拒」「token 临期时
// 网关不缓存」这类场景。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	authv1 "github.com/plsenp/linkx/proto/linkx/auth/v1"
)

type config struct {
	Listen      string           `json:"listen"`
	AdminListen string           `json:"admin_listen"`
	TTL         duration         `json:"ttl"`
	Tokens      map[string]int64 `json:"tokens"`
}

type duration time.Duration

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = duration(v)
	return nil
}

// server 持有 token 表。revoke / expire 通过管理端口改它,验证吊销语义。
type server struct {
	authv1.UnimplementedAuthServiceServer

	mu     sync.Mutex
	tokens map[string]int64
	ttl    time.Duration

	revoked map[string]bool
	expiry  map[string]time.Time
}

func (s *server) Verify(_ context.Context, req *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.revoked[req.GetToken()] {
		return nil, status.Error(codes.Unauthenticated, "token revoked")
	}
	uid, ok := s.tokens[req.GetToken()]
	if !ok || uid <= 0 {
		return nil, status.Error(codes.Unauthenticated, "unknown token")
	}
	exp := time.Now().Add(s.ttl)
	if e, ok := s.expiry[req.GetToken()]; ok {
		exp = e
	}
	return &authv1.VerifyResponse{Uid: uid, ExpiresAt: exp.Unix()}, nil
}

// adminHandler 提供 revoke / expire 两个钩子。
//
// 它是 mock 自己的事,不进 proto:认证服务的管理面属于它自己,linkx 的契约
// 里不应该出现「怎么吊销一个 token」—— 那正是这次改动要划清的边界。
func (s *server) adminHandler() http.Handler {
	mux := http.NewServeMux()
	type body struct {
		Token string `json:"token"`
		In    int64  `json:"in"`
	}
	mux.HandleFunc("POST /revoke", func(w http.ResponseWriter, r *http.Request) {
		var b body
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil || b.Token == "" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.revoked[b.Token] = true
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /expire", func(w http.ResponseWriter, r *http.Request) {
		var b body
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil || b.Token == "" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.expiry[b.Token] = time.Now().Add(time.Duration(b.In) * time.Second)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "authmock.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("authmock stopped", "err", err)
		os.Exit(1)
	}
}

func run(path string) error {
	var cfg config
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config: %w", err)
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return fmt.Errorf("parse config: %w", err)
	}
	if cfg.Listen == "" {
		cfg.Listen = ":9100"
	}
	if cfg.AdminListen == "" {
		cfg.AdminListen = ":9101"
	}
	if cfg.TTL == 0 {
		cfg.TTL = duration(time.Hour)
	}
	if len(cfg.Tokens) == 0 {
		return errors.New("tokens 不能为空:空表意味着没人能认证")
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(log)

	srv := &server{
		tokens:  cfg.Tokens,
		ttl:     time.Duration(cfg.TTL),
		revoked: make(map[string]bool),
		expiry:  make(map[string]time.Time),
	}

	glis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Listen, err)
	}
	gs := grpc.NewServer()
	authv1.RegisterAuthServiceServer(gs, srv)

	al, err := net.Listen("tcp", cfg.AdminListen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.AdminListen, err)
	}
	as := &http.Server{Handler: srv.adminHandler()}

	errCh := make(chan error, 2)
	go func() {
		if err := gs.Serve(glis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("grpc: %w", err)
		}
	}()
	go func() {
		if err := as.Serve(al); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("admin: %w", err)
		}
	}()

	log.Info("authmock started", "grpc", cfg.Listen, "admin", cfg.AdminListen, "tokens", len(cfg.Tokens))

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-errCh:
		return err
	case <-sigCtx.Done():
	}

	// 管理端口先停:关停期间不应再接受「改 token 状态」的请求。
	sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = as.Shutdown(sctx)
	gs.GracefulStop()
	return nil
}
