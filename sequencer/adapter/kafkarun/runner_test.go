package kafkarun

import (
	"strings"
	"testing"
)

// checkPartitionCounts 是启动校验的纯函数部分。它守的是 seq 方案唯一的
// 运维不变量:同一个 conv 的所有记录必须由同一个分区处理。
func TestCheckPartitionCounts(t *testing.T) {
	tests := []struct {
		name     string
		raw, seq int
		expected int
		wantErr  string // 空 = 期望通过
	}{
		{name: "equal and matches expectation", raw: 64, seq: 64, expected: 64},
		{name: "equal without expectation", raw: 64, seq: 64, expected: 0},
		{name: "raw/seq mismatch", raw: 64, seq: 32, expected: 0, wantErr: "不一致"},
		{name: "topic differs from config", raw: 128, seq: 128, expected: 64, wantErr: "不一致"},
		{name: "empty metadata", raw: 0, seq: 0, expected: 64, wantErr: "empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkPartitionCounts(tt.raw, tt.seq, tt.expected)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("checkPartitionCounts(%d,%d,%d) = %v, want nil",
						tt.raw, tt.seq, tt.expected, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkPartitionCounts(%d,%d,%d) = nil, want error containing %q",
					tt.raw, tt.seq, tt.expected, tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// 分区数漂移之所以必须拒绝启动,是因为它不会在运行时立刻报错,
// 只会让同一个 conv 落到两个分区、产生重复 seq。错误信息要把这个后果写出来,
// 否则运维只会看到「配置不一致」而不知道严重性。
func TestCheckPartitionCountsExplainsDuplicateSeq(t *testing.T) {
	err := checkPartitionCounts(128, 128, 64)
	if err == nil || !strings.Contains(err.Error(), "重复 seq") {
		t.Fatalf("error = %v, want it to mention 重复 seq", err)
	}
}
