// Package config 是两个进程入口共用的配置读取工具。
//
// 只做"读 JSON + 类型转换",不认识任何业务字段 —— 每个 cmd 自己定义结构体。
// 形态 B 会有五个 cmd,这些琐事不该各写一遍。
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"
)

// Duration 让 JSON 里可以写 "5s" 这种可读值,而不是纳秒整数。
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf(`时长必须写成字符串,例如 "5s"`)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Std 转回标准库类型。零值返回 0,由调用方决定默认值。
func (d Duration) Std() time.Duration { return time.Duration(d) }

// Load 读 JSON 文件并反序列化,**拒绝未知字段**。
//
// 为什么严格:配置拼错一个字母的后果是"默认值继续生效",而很多默认值是
// 安全相关或行为相关的 —— 把 pusher.enabled 写成 pusher.enable 只会让
// pusher 保持默认开启;把 object_store.endpoint 拼错只会让冷读保持关闭。
// 这些都不会报错,只会在运行时表现成"功能怎么没生效"。启动期报一个
// "unknown field" 比在线上猜便宜得多。
//
// 代价是:用新版配置跑旧版二进制会启动失败(旧版不认识新字段)。这同样是
// 我们希望的结果 —— 静默忽略一个决定行为的字段,比启动失败危险。
//
// 文件不存在时的错误可以用 errors.Is(err, fs.ErrNotExist) 判断。
func Load(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("parse config %s: %w", path, err)
	}
	return nil
}

func ParseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
