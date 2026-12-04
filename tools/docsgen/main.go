// Command docsgen 生成并校验 docs/INDEX.md。
//
// 文档条目是带 frontmatter 的 Markdown;这个工具是唯一的索引来源,
// 避免手写目录与文件列表漂移。CI 用 -check 模式。
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

type doc struct {
	ID          string
	Title       string
	Type        string
	Status      string
	Areas       []string
	Owners      []string
	Updated     time.Time
	ReviewAfter time.Time
	Related     []string
	Path        string // 相对仓库根
}

var (
	indexedDirs = []string{
		"docs/start",
		"docs/overview",
		"docs/reference",
		"docs/runbooks",
		"docs/adr",
		"docs/plans",
	}
	archiveDir = "docs/archive"

	typeForDir = map[string]string{
		"docs/start":     "start",
		"docs/overview":  "overview",
		"docs/reference": "reference",
		"docs/runbooks":  "runbook",
		"docs/adr":       "adr",
		"docs/plans":     "plan",
	}

	validStatus = map[string]bool{
		"draft": true, "active": true, "deprecated": true, "archived": true,
	}

	idPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

	linkPattern = regexp.MustCompile(`\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)`)
	imgPattern  = regexp.MustCompile(`!\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)`)
)

func main() {
	check := flag.Bool("check", false, "校验 frontmatter/链接/索引是否是生成结果,不写文件")
	area := flag.String("area", "", "只渲染指定 area 的条目")
	flag.Parse()

	root, err := repoRoot()
	if err != nil {
		fail(err)
	}

	docs, errs := loadDocs(root)
	errs = append(errs, validate(docs)...)
	index := render(docs, *area)

	if *check {
		old, readErr := os.ReadFile(filepath.Join(root, "docs/INDEX.md"))
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("读取 docs/INDEX.md: %w", readErr))
		} else if string(old) != index {
			errs = append(errs, errors.New("docs/INDEX.md 不是最新:运行 go run ./tools/docsgen"))
		}
	} else if len(errs) == 0 {
		if err := os.WriteFile(filepath.Join(root, "docs/INDEX.md"), []byte(index), 0o644); err != nil {
			fail(err)
		}
	}

	errs = append(errs, checkLinks(root)...)
	if len(errs) > 0 {
		for _, err := range errs {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
	fmt.Printf("docs: %d 个条目,索引与链接一致\n", len(docs))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		// 优先按 docs/ 识别项目根,这样工具可以复制到非 Go 项目使用。
		if _, err := os.Stat(filepath.Join(dir, "docs")); err == nil {
			return dir, nil
		}
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("找不到项目根(docs/ 或 go.mod)")
		}
		dir = parent
	}
}

func loadDocs(root string) ([]doc, []error) {
	var docs []doc
	var errs []error

	for _, rel := range indexedDirs {
		dir := filepath.Join(root, rel)
		if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			continue
		}
		sub, subErrs := loadNested(root, dir, typeForDir[rel])
		docs = append(docs, sub...)
		errs = append(errs, subErrs...)
	}

	// archive 是可选的:有 frontmatter 才进索引。
	archive, archiveErrs := loadNested(root, filepath.Join(root, archiveDir), "archive")
	docs = append(docs, archive...)
	errs = append(errs, archiveErrs...)

	sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })
	return docs, errs
}

func loadNested(root, dir, wantType string) ([]doc, []error) {
	var docs []doc
	var errs []error
	_ = filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			errs = append(errs, err)
			return nil
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			errs = append(errs, readErr)
			return nil
		}
		if !strings.HasPrefix(string(data), "---\n") {
			if wantType == "archive" {
				return nil // 旧原文可以不带 frontmatter
			}
			errs = append(errs, fmt.Errorf("%s: 缺少 frontmatter", rel(root, path)))
			return nil
		}
		d, loadErr := loadOne(root, path, wantType)
		if loadErr != nil {
			errs = append(errs, loadErr)
			return nil
		}
		docs = append(docs, d)
		return nil
	})
	return docs, errs
}

func loadOne(root, path, wantType string) (doc, error) {
	relPath := rel(root, path)
	data, err := os.ReadFile(path)
	if err != nil {
		return doc{}, err
	}
	fields, err := parseFrontmatter(string(data))
	if err != nil {
		return doc{}, fmt.Errorf("%s: %w", relPath, err)
	}

	d := doc{
		ID:      fields.one("id"),
		Title:   fields.one("title"),
		Type:    fields.one("type"),
		Status:  fields.one("status"),
		Areas:   fields.list("area"),
		Owners:  fields.list("owners"),
		Related: fields.list("related"),
		Path:    relPath,
	}
	if d.Type == "" {
		d.Type = wantType
	}
	if d.Updated, err = parseDate(fields.one("updated")); err != nil {
		return doc{}, fmt.Errorf("%s: updated: %w", relPath, err)
	}
	if raw := fields.one("review_after"); raw != "" {
		if d.ReviewAfter, err = parseDate(raw); err != nil {
			return doc{}, fmt.Errorf("%s: review_after: %w", relPath, err)
		}
	}
	return d, nil
}

func validate(docs []doc) []error {
	var errs []error
	seen := map[string]string{}
	ids := map[string]bool{}
	for _, d := range docs {
		ids[d.ID] = true
	}

	for _, d := range docs {
		where := d.Path
		if !idPattern.MatchString(d.ID) {
			errs = append(errs, fmt.Errorf("%s: id %q 必须是小写字母/数字/连字符", where, d.ID))
		}
		if prev, ok := seen[d.ID]; ok {
			errs = append(errs, fmt.Errorf("%s: id %q 与 %s 重复", where, d.ID, prev))
		}
		seen[d.ID] = where

		if d.Title == "" {
			errs = append(errs, fmt.Errorf("%s: title 不能为空", where))
		}
		if !validStatus[d.Status] {
			errs = append(errs, fmt.Errorf("%s: status %q 不在 draft/active/deprecated/archived", where, d.Status))
		}
		if d.Updated.IsZero() {
			errs = append(errs, fmt.Errorf("%s: updated 不能为空", where))
		}
		if len(d.Areas) == 0 {
			errs = append(errs, fmt.Errorf("%s: area 不能为空", where))
		}
		if len(d.Owners) == 0 {
			errs = append(errs, fmt.Errorf("%s: owners 不能为空", where))
		}
		if d.Type != "archive" && d.Status == "archived" {
			errs = append(errs, fmt.Errorf("%s: 非 archive 条目不能是 archived", where))
		}
		if d.Type == "archive" && d.Status != "archived" {
			errs = append(errs, fmt.Errorf("%s: archive 条目的 status 必须是 archived", where))
		}
		for _, id := range d.Related {
			if !ids[id] {
				errs = append(errs, fmt.Errorf("%s: related %q 不存在", where, id))
			}
		}
	}
	return errs
}

func render(docs []doc, onlyArea string) string {
	filtered := docs
	if onlyArea != "" {
		filtered = nil
		for _, d := range docs {
			for _, a := range d.Areas {
				if a == onlyArea {
					filtered = append(filtered, d)
					break
				}
			}
		}
	}

	var b strings.Builder
	b.WriteString("<!-- 由 tools/docsgen 生成,不要手改;运行 go run ./tools/docsgen 更新 -->\n\n")
	b.WriteString("# 文档索引\n\n")
	b.WriteString("> 先按角色进入,再用下面的表过滤。文档规范见 [README](README.md)。\n\n")
	b.WriteString("## 按角色\n\n")
	b.WriteString("- [接手 / 改代码](start/developer.md)\n")
	b.WriteString("- [运维 / 排障](start/operator.md)\n")
	b.WriteString("- [外部接入](start/integrator.md)\n")
	b.WriteString("- [产品 / 管理](start/product.md)\n")
	b.WriteString("- [执行队列](issues/INDEX.md)\n\n")

	sections := []struct {
		Type  string
		Title string
	}{
		{"overview", "总览"},
		{"reference", "当前实现"},
		{"runbook", "运维手册"},
		{"adr", "决策记录"},
		{"plan", "计划"},
		{"archive", "历史归档"},
	}
	for _, section := range sections {
		var rows []doc
		for _, d := range filtered {
			if d.Type == section.Type {
				rows = append(rows, d)
			}
		}
		if len(rows) == 0 {
			continue
		}
		fmt.Fprintf(&b, "## %s\n\n", section.Title)
		b.WriteString("| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |\n")
		b.WriteString("|---|---|---|---|---|---|\n")
		for _, d := range rows {
			fmt.Fprintf(&b, "| [`%s`](%s) | %s | %s | %s | %s | %s |\n",
				d.ID, strings.TrimPrefix(d.Path, "docs/"), d.Title, d.Status,
				strings.Join(d.Areas, ", "), strings.Join(d.Owners, ", "),
				d.Updated.Format("2006-01-02"))
		}
		b.WriteString("\n")
	}
	if onlyArea == "" {
		b.WriteString("## 维护\n\n")
		b.WriteString("- `go run ./tools/docsgen` 重新生成本页;\n")
		b.WriteString("- `go run ./tools/docsgen -check` 在 CI 校验 frontmatter、链接与索引;\n")
		b.WriteString("- `go run ./tools/docsgen -area sequencer` 只看一个领域。\n")
	}
	return b.String()
}

func checkLinks(root string) []error {
	var errs []error
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		name := entry.Name()
		if entry.IsDir() {
			switch name {
			case ".git", ".tmp", ".toolchain", ".cache", ".dart_tool",
				"node_modules", "target", "vendor":
				return filepath.SkipDir
			}
			// iOS/构建目录里是 Xcode/Flutter 生成的第三方 README,不参与本项目检查。
			if strings.Contains(path, filepath.Join("linkx_demo", "ios")) ||
				strings.Contains(path, filepath.Join("linkx_demo", "build")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".md") {
			return nil
		}
		// 归档原文是历史快照,链接可能指向当时的路径,不参与链接检查。
		// archive/README.md 是当前导航,仍检查。
		if strings.HasPrefix(rel(root, path), "docs/archive/") &&
			path != filepath.Join(root, "docs/archive/README.md") {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			errs = append(errs, readErr)
			return nil
		}
		for _, re := range []*regexp.Regexp{linkPattern, imgPattern} {
			for _, m := range re.FindAllStringSubmatch(string(data), -1) {
				target := strings.TrimSpace(m[1])
				if target == "" || strings.HasPrefix(target, "#") ||
					strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") ||
					strings.HasPrefix(target, "mailto:") || strings.HasPrefix(target, "/") {
					continue
				}
				target = strings.SplitN(target, "#", 2)[0]
				target = strings.SplitN(target, "?", 2)[0]
				if target == "" {
					continue
				}
				if _, statErr := os.Stat(filepath.Join(filepath.Dir(path), target)); statErr != nil {
					errs = append(errs, fmt.Errorf("%s: 链接目标不存在: %s", rel(root, path), target))
				}
			}
		}
		return nil
	})
	if err != nil {
		errs = append(errs, err)
	}
	return errs
}

func rel(root, path string) string {
	r, err := filepath.Rel(root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(r)
}

type fields map[string]string

func (f fields) one(key string) string {
	return strings.Trim(strings.TrimSpace(f[key]), `"'`)
}
func (f fields) list(key string) []string {
	raw := strings.TrimSpace(f[key])
	raw = strings.TrimPrefix(raw, "[")
	raw = strings.TrimSuffix(raw, "]")
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if s := strings.Trim(strings.TrimSpace(part), `"'`); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseFrontmatter(text string) (fields, error) {
	lines := strings.Split(text, "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "---" {
		return nil, errors.New("缺少 frontmatter(首行必须是 ---)")
	}
	out := fields{}
	closed := false
	for _, line := range lines[1:] {
		if strings.TrimSpace(line) == "---" {
			closed = true
			break
		}
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			return nil, fmt.Errorf("frontmatter 行格式错误: %q", line)
		}
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	if !closed {
		return nil, errors.New("frontmatter 没有结束的 ---")
	}
	return out, nil
}

func parseDate(raw string) (time.Time, error) {
	if strings.TrimSpace(raw) == "" {
		return time.Time{}, errors.New("不能为空")
	}
	return time.Parse("2006-01-02", strings.TrimSpace(raw))
}
