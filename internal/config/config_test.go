package config

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// 拼错 key 必须启动失败,而不是静默落回默认值。
//
// 默认值常常是行为相关的(pusher 默认开、冷读默认关),静默忽略一个拼错
// 的键会让运维以为改生效了,实际跑的是默认行为 —— 这类问题在线上表现为
// "功能怎么没生效",排查成本远高于启动失败。
func TestLoadRejectsUnknownFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.json")
	if err := os.WriteFile(path, []byte(`{"known": 1, "unknown_field": 2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var v struct {
		Known int `json:"known"`
	}
	err := Load(path, &v)
	if err == nil {
		t.Fatal("未知字段应返回错误")
	}
	if !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("错误应指出未知字段,得到 %v", err)
	}
}

// 正常配置照常解析,时长仍走 "5s" 这种字符串。
func TestLoadParsesKnownFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.json")
	if err := os.WriteFile(path, []byte(`{"timeout": "5s", "level": "warn"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var v struct {
		Timeout Duration `json:"timeout"`
		Level   string   `json:"level"`
	}
	if err := Load(path, &v); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if v.Timeout.Std() != 5*time.Second || v.Level != "warn" {
		t.Fatalf("parsed = %+v", v)
	}
}

func TestLoadMissingFile(t *testing.T) {
	var v map[string]any
	err := Load(filepath.Join(t.TempDir(), "nope.json"), &v)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
}

// 时长必须写字符串:数字(纳秒)是可读性的灾难,也最容易写错单位。
func TestDurationRejectsNumber(t *testing.T) {
	var d Duration
	if err := d.UnmarshalJSON([]byte(`5000`)); err == nil {
		t.Fatal("数字形式应报错")
	}
	if err := d.UnmarshalJSON([]byte(`"250ms"`)); err != nil {
		t.Fatalf("字符串形式: %v", err)
	}
	if d.Std() != 250*time.Millisecond {
		t.Fatalf("d = %v", d.Std())
	}
}
