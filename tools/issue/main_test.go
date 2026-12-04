package main

import (
	"strings"
	"testing"
)

func TestSlugify(t *testing.T) {
	cases := map[string]string{
		"Fix Gateway Retry":   "fix-gateway-retry",
		"网关 TIMEOUT/RETRY 语义": "timeout-retry",
		"  a__b  ":            "a-b",
	}
	for in, want := range cases {
		if got := slugify(in); got != want {
			t.Errorf("slugify(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNormalizeID(t *testing.T) {
	for _, in := range []string{"1", "0001", "#1", "issue-0001"} {
		got, err := normalizeID(in)
		if err != nil {
			t.Fatalf("normalizeID(%q): %v", in, err)
		}
		if got != "issue-0001" {
			t.Errorf("normalizeID(%q) = %q", in, got)
		}
	}
	if _, err := normalizeID("0"); err == nil {
		t.Error("normalizeID(0) 应该报错")
	}
}

func TestAppendResolution(t *testing.T) {
	body := "# t\n\n## 关闭结论\n\n（done/wontfix 时填;链接到更新后的 reference）\n\n## 后续\n\nkeep\n"
	got := appendResolution(body, "根因 + 修复")
	if strings.Contains(got, "done/wontfix 时填") {
		t.Fatal("占位文本没有被替换")
	}
	if !strings.Contains(got, "根因 + 修复") || !strings.Contains(got, "## 后续") {
		t.Fatalf("关闭结论或后续段丢失:\n%s", got)
	}
	if !hasResolution(got) {
		t.Fatal("hasResolution 应为 true")
	}
}

func TestRenderParseRoundTrip(t *testing.T) {
	it := issue{
		ID:       "issue-0001",
		Title:    "标题: 带冒号",
		Kind:     "bug",
		Status:   "open",
		Priority: "P1",
		Areas:    []string{"gateway", "ingress"},
		Owners:   []string{"shen"},
		Created:  "2026-12-04",
		Updated:  "2026-12-04",
		Body:     "# t\n\n## 关闭结论\n",
	}
	got, err := parseIssue(renderIssue(it))
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != it.ID || got.Title != it.Title || got.Kind != it.Kind ||
		got.Status != it.Status || got.Priority != it.Priority {
		t.Fatalf("round trip 不一致: %+v", got)
	}
	if len(got.Areas) != 2 || got.Areas[0] != "gateway" || got.Areas[1] != "ingress" {
		t.Fatalf("areas = %v", got.Areas)
	}
}

func TestValidateDoneNeedsResolution(t *testing.T) {
	base := issue{
		ID: "issue-0001", Title: "t", Kind: "task", Status: "done",
		Priority: "P2", Areas: []string{"platform"}, Owners: []string{"shen"},
		Created: "2026-12-04", Updated: "2026-12-04", Closed: "2026-12-04",
		Path: "docs/issues/0001.md", Body: "# t\n\n## 关闭结论\n",
	}
	if errs := validate([]issue{base}); len(errs) == 0 {
		t.Fatal("done 缺关闭结论应该报错")
	}
	base.Body = appendResolution(base.Body, "done")
	if errs := validate([]issue{base}); len(errs) != 0 {
		t.Fatalf("完整 done 不应报错: %v", errs)
	}
}
