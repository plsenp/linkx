// Command issue 是本地 Issue tracker。
//
// 一个 issue 一个 Markdown 文件,状态在 frontmatter;INDEX/BOARD 由本工具生成。
// 没有 remote 时,git 历史就是时间线:分支和 commit 引用 issue id 即可。
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
)

const (
	issuesDir = "docs/issues"
	indexPath = "docs/issues/INDEX.md"
	boardPath = "docs/issues/BOARD.md"
)

var (
	issueIDPattern = regexp.MustCompile(`^issue-(\d{4})$`)
	slugPattern    = regexp.MustCompile(`[^a-z0-9]+`)

	validKind     = map[string]bool{"bug": true, "feature": true, "task": true, "doc": true}
	validStatus   = map[string]bool{"open": true, "in-progress": true, "blocked": true, "done": true, "wontfix": true}
	validPriority = map[string]bool{"P0": true, "P1": true, "P2": true, "P3": true}
)

type issue struct {
	ID        string
	Title     string
	Kind      string
	Status    string
	Priority  string
	Areas     []string
	Owners    []string
	Created   string
	Updated   string
	Closed    string
	BlockedBy string
	Plan      string
	Related   []string
	Path      string // 相对仓库根
	Body      string
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	root, err := repoRoot()
	if err != nil {
		fail(err)
	}
	switch os.Args[1] {
	case "new":
		cmdNew(root, os.Args[2:])
	case "list":
		cmdList(root, os.Args[2:])
	case "close":
		cmdClose(root, os.Args[2:])
	case "board":
		cmdBoard(root)
	case "check":
		cmdCheck(root)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `用法:
  issue new -title ... [-kind bug|feature|task|doc] [-priority P0..P3] [-area a,b] [-owners shen] [-slug slug] [-plan id] [-related id]
  issue list [-status open,in-progress,blocked] [-area x] [-priority P1] [-all]
  issue close -id 1 -resolution "..." [-wontfix]
  issue board
  issue check`)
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

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func today() string { return time.Now().Format("2006-01-02") }

func cmdNew(root string, args []string) {
	fs := flag.NewFlagSet("new", flag.ExitOnError)
	title := fs.String("title", "", "标题(必填)")
	kind := fs.String("kind", "task", "bug|feature|task|doc")
	priority := fs.String("priority", "P2", "P0|P1|P2|P3")
	areas := fs.String("area", "platform", "领域,逗号分隔")
	owners := fs.String("owners", "shen", "负责人,逗号分隔")
	slug := fs.String("slug", "", "文件名 slug;空则从标题生成")
	plan := fs.String("plan", "", "关联的 plan id")
	related := fs.String("related", "", "关联条目 id,逗号分隔")
	_ = fs.Parse(args)

	if strings.TrimSpace(*title) == "" {
		fail(errors.New("new: -title 不能为空"))
	}
	if !validKind[*kind] {
		fail(fmt.Errorf("new: kind %q 不在 bug/feature/task/doc", *kind))
	}
	if !validPriority[*priority] {
		fail(fmt.Errorf("new: priority %q 不在 P0/P1/P2/P3", *priority))
	}

	issues, err := loadIssues(root)
	if err != nil {
		fail(err)
	}
	next := 1
	for _, it := range issues {
		n, err := issueNumber(it.ID)
		if err == nil && n >= next {
			next = n + 1
		}
	}

	s := *slug
	if s == "" {
		s = slugify(*title)
	}
	if s == "" {
		s = "task"
	}
	id := fmt.Sprintf("issue-%04d", next)
	filename := fmt.Sprintf("%04d-%s.md", next, s)
	path := filepath.Join(root, issuesDir, filename)
	if _, err := os.Stat(path); err == nil {
		fail(fmt.Errorf("%s 已存在", path))
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		fail(err)
	}

	now := today()
	it := issue{
		ID:       id,
		Title:    strings.TrimSpace(*title),
		Kind:     *kind,
		Status:   "open",
		Priority: *priority,
		Areas:    splitList(*areas),
		Owners:   splitList(*owners),
		Created:  now,
		Updated:  now,
		Plan:     *plan,
		Related:  splitList(*related),
		Path:     filepath.ToSlash(filepath.Join(issuesDir, filename)),
		Body:     newBody(*title, *kind, splitList(*owners), now),
	}
	if err := os.WriteFile(path, []byte(renderIssue(it)), 0o644); err != nil {
		fail(err)
	}
	if err := writeBoard(root); err != nil {
		fail(err)
	}
	fmt.Println(it.Path)
}

func cmdList(root string, args []string) {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	status := fs.String("status", "open,in-progress,blocked", "状态,逗号分隔")
	area := fs.String("area", "", "领域过滤")
	priority := fs.String("priority", "", "优先级过滤")
	all := fs.Bool("all", false, "显示全部(含 done/wontfix)")
	_ = fs.Parse(args)

	issues, err := loadIssues(root)
	if err != nil {
		fail(err)
	}
	wantStatus := map[string]bool{}
	if !*all {
		for _, s := range splitList(*status) {
			wantStatus[s] = true
		}
	}
	var rows []issue
	for _, it := range issues {
		if !*all && !wantStatus[it.Status] {
			continue
		}
		if *area != "" && !contains(it.Areas, *area) {
			continue
		}
		if *priority != "" && it.Priority != *priority {
			continue
		}
		rows = append(rows, it)
	}
	sort.Slice(rows, func(i, j int) bool {
		if priorityRank(rows[i].Priority) != priorityRank(rows[j].Priority) {
			return priorityRank(rows[i].Priority) < priorityRank(rows[j].Priority)
		}
		return rows[i].ID < rows[j].ID
	})
	if len(rows) == 0 {
		fmt.Println("没有匹配的 issue")
		return
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ID\t状态\t优先级\t领域\t标题\t负责人\t更新")
	for _, it := range rows {
		fmt.Fprintf(w, "#%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			strings.TrimPrefix(it.ID, "issue-"), it.Status, it.Priority,
			strings.Join(it.Areas, ","), it.Title, strings.Join(it.Owners, ","), it.Updated)
	}
	_ = w.Flush()
}

func cmdClose(root string, args []string) {
	fs := flag.NewFlagSet("close", flag.ExitOnError)
	rawID := fs.String("id", "", "issue 编号(1 / 0001 / issue-0001)")
	resolution := fs.String("resolution", "", "关闭结论(必填)")
	wontfix := fs.Bool("wontfix", false, "标记为 wontfix")
	_ = fs.Parse(args)

	if strings.TrimSpace(*rawID) == "" {
		fail(errors.New("close: -id 不能为空"))
	}
	if strings.TrimSpace(*resolution) == "" {
		fail(errors.New("close: -resolution 不能为空"))
	}
	issues, err := loadIssues(root)
	if err != nil {
		fail(err)
	}
	want, err := normalizeID(*rawID)
	if err != nil {
		fail(err)
	}
	var found *issue
	for i := range issues {
		if issues[i].ID == want {
			found = &issues[i]
			break
		}
	}
	if found == nil {
		fail(fmt.Errorf("close: 找不到 %s", want))
	}

	status := "done"
	if *wontfix {
		status = "wontfix"
	}
	found.Status = status
	found.Updated = today()
	found.Closed = today()
	found.Body = appendResolution(found.Body, *resolution)

	path := filepath.Join(root, found.Path)
	if err := os.WriteFile(path, []byte(renderIssue(*found)), 0o644); err != nil {
		fail(err)
	}
	if err := writeBoard(root); err != nil {
		fail(err)
	}
	fmt.Printf("closed %s (%s)\n", found.ID, status)
}

func cmdBoard(root string) {
	if err := writeBoard(root); err != nil {
		fail(err)
	}
	fmt.Println("docs/issues/INDEX.md, docs/issues/BOARD.md")
}

func cmdCheck(root string) {
	issues, errs := loadIssuesErr(root)
	errs = append(errs, validate(issues)...)
	index, board := renderIndex(issues), renderBoard(issues)
	if got, err := os.ReadFile(filepath.Join(root, indexPath)); err != nil {
		errs = append(errs, fmt.Errorf("读取 %s: %w", indexPath, err))
	} else if string(got) != index {
		errs = append(errs, fmt.Errorf("%s 不是最新:运行 go run ./tools/issue board", indexPath))
	}
	if got, err := os.ReadFile(filepath.Join(root, boardPath)); err != nil {
		errs = append(errs, fmt.Errorf("读取 %s: %w", boardPath, err))
	} else if string(got) != board {
		errs = append(errs, fmt.Errorf("%s 不是最新:运行 go run ./tools/issue board", boardPath))
	}
	if len(errs) > 0 {
		for _, err := range errs {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
	fmt.Printf("issues: %d 个,索引与看板一致\n", len(issues))
}

func writeBoard(root string) error {
	issues, err := loadIssues(root)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(root, issuesDir), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(root, indexPath), []byte(renderIndex(issues)), 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, boardPath), []byte(renderBoard(issues)), 0o644)
}

func loadIssues(root string) ([]issue, error) {
	issues, errs := loadIssuesErr(root)
	if len(errs) > 0 {
		return nil, errs[0]
	}
	return issues, nil
}

func loadIssuesErr(root string) ([]issue, []error) {
	var issues []issue
	var errs []error
	dir := filepath.Join(root, issuesDir)
	_ = filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			errs = append(errs, err)
			return nil
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".md") {
			return nil
		}
		switch entry.Name() {
		case "INDEX.md", "BOARD.md", "README.md":
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			errs = append(errs, readErr)
			return nil
		}
		it, parseErr := parseIssue(string(data))
		if parseErr != nil {
			errs = append(errs, fmt.Errorf("%s: %w", rel(root, path), parseErr))
			return nil
		}
		it.Path = rel(root, path)
		issues = append(issues, it)
		return nil
	})
	sort.Slice(issues, func(i, j int) bool { return issues[i].ID < issues[j].ID })
	return issues, errs
}

func validate(issues []issue) []error {
	var errs []error
	seen := map[string]string{}
	for _, it := range issues {
		where := it.Path
		if !issueIDPattern.MatchString(it.ID) {
			errs = append(errs, fmt.Errorf("%s: id %q 必须是 issue-0000 形式", where, it.ID))
		}
		if prev, ok := seen[it.ID]; ok {
			errs = append(errs, fmt.Errorf("%s: id %q 与 %s 重复", where, it.ID, prev))
		}
		seen[it.ID] = where
		if it.Title == "" {
			errs = append(errs, fmt.Errorf("%s: title 不能为空", where))
		}
		if !validKind[it.Kind] {
			errs = append(errs, fmt.Errorf("%s: kind %q 不在 bug/feature/task/doc", where, it.Kind))
		}
		if !validStatus[it.Status] {
			errs = append(errs, fmt.Errorf("%s: status %q 不在 open/in-progress/blocked/done/wontfix", where, it.Status))
		}
		if !validPriority[it.Priority] {
			errs = append(errs, fmt.Errorf("%s: priority %q 不在 P0/P1/P2/P3", where, it.Priority))
		}
		if len(it.Areas) == 0 {
			errs = append(errs, fmt.Errorf("%s: area 不能为空", where))
		}
		if len(it.Owners) == 0 {
			errs = append(errs, fmt.Errorf("%s: owners 不能为空", where))
		}
		if _, err := time.Parse("2006-01-02", it.Created); err != nil {
			errs = append(errs, fmt.Errorf("%s: created 不是 YYYY-MM-DD", where))
		}
		if _, err := time.Parse("2006-01-02", it.Updated); err != nil {
			errs = append(errs, fmt.Errorf("%s: updated 不是 YYYY-MM-DD", where))
		}
		if it.Status == "done" || it.Status == "wontfix" {
			if it.Closed == "" {
				errs = append(errs, fmt.Errorf("%s: %s 必须有 closed 日期", where, it.Status))
			} else if _, err := time.Parse("2006-01-02", it.Closed); err != nil {
				errs = append(errs, fmt.Errorf("%s: closed 不是 YYYY-MM-DD", where))
			}
			if !hasResolution(it.Body) {
				errs = append(errs, fmt.Errorf("%s: %s 必须有非空的「关闭结论」", where, it.Status))
			}
		}
		if it.Status == "blocked" && it.BlockedBy == "" {
			errs = append(errs, fmt.Errorf("%s: blocked 必须有 blocked_by", where))
		}
	}
	return errs
}

func parseIssue(text string) (issue, error) {
	fields, body, err := splitFrontmatter(text)
	if err != nil {
		return issue{}, err
	}
	it := issue{
		ID:        fields.one("id"),
		Title:     fields.one("title"),
		Kind:      fields.one("kind"),
		Status:    fields.one("status"),
		Priority:  fields.one("priority"),
		Areas:     fields.list("area"),
		Owners:    fields.list("owners"),
		Created:   fields.one("created"),
		Updated:   fields.one("updated"),
		Closed:    fields.one("closed"),
		BlockedBy: fields.one("blocked_by"),
		Plan:      fields.one("plan"),
		Related:   fields.list("related"),
		Body:      body,
	}
	if typ := fields.one("type"); typ != "" && typ != "issue" {
		return issue{}, fmt.Errorf("type 必须是 issue,得到 %q", typ)
	}
	return it, nil
}

func renderIssue(it issue) string {
	var b strings.Builder
	b.WriteString("---\n")
	writeField(&b, "id", it.ID)
	writeField(&b, "title", it.Title)
	b.WriteString("type: issue\n")
	writeField(&b, "kind", it.Kind)
	writeField(&b, "status", it.Status)
	writeField(&b, "priority", it.Priority)
	writeField(&b, "area", strings.Join(it.Areas, ", "))
	writeField(&b, "owners", strings.Join(it.Owners, ", "))
	writeField(&b, "created", it.Created)
	writeField(&b, "updated", it.Updated)
	if it.Closed != "" {
		writeField(&b, "closed", it.Closed)
	}
	if it.BlockedBy != "" {
		writeField(&b, "blocked_by", it.BlockedBy)
	}
	if it.Plan != "" {
		writeField(&b, "plan", it.Plan)
	}
	if len(it.Related) > 0 {
		writeField(&b, "related", strings.Join(it.Related, ", "))
	}
	b.WriteString("---\n\n")
	b.WriteString(strings.TrimLeft(it.Body, "\n"))
	if !strings.HasSuffix(b.String(), "\n") {
		b.WriteString("\n")
	}
	return b.String()
}

func writeField(b *strings.Builder, key, value string) {
	if value == "" {
		return
	}
	fmt.Fprintf(b, "%s: %s\n", key, value)
}

func newBody(title, kind string, owners []string, date string) string {
	hint := "为什么做;bug 写现象、复现步骤、期望行为。"
	switch kind {
	case "bug":
		hint = "现象 / 复现步骤 / 期望行为 / 影响范围。"
	case "feature":
		hint = "背景 / 目标 / 非目标;大功能先建 plan。"
	case "doc":
		hint = "哪篇文档、为什么改、读者受什么影响。"
	}
	return fmt.Sprintf(`# %s

> TL;DR:一句话说清问题/目标。
> 验收:3 条以内 ｜ 负责人:%s ｜ 创建:%s

## 背景 / 复现

%s

## 验收标准

- [ ]
- [ ]

## 实现记录

（分支、commit、关键改动;不要写流水账）

## 决策 / 讨论

（只留结论;过程在 commit message）

## 关闭结论

（done/wontfix 时填;链接到更新后的 reference）
`, title, strings.Join(owners, ", "), date, hint)
}

func appendResolution(body, resolution string) string {
	const heading = "## 关闭结论"
	lines := strings.Split(body, "\n")
	start := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == heading {
			start = i
			break
		}
	}
	res := strings.TrimSpace(resolution)
	if start < 0 {
		return strings.TrimRight(body, "\n") + "\n\n" + heading + "\n\n" + res + "\n"
	}
	end := len(lines)
	for i := start + 1; i < len(lines); i++ {
		if strings.HasPrefix(strings.TrimSpace(lines[i]), "## ") {
			end = i
			break
		}
	}
	section := []string{}
	for _, line := range lines[start+1 : end] {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "（done/wontfix") || strings.HasPrefix(t, "(done/wontfix") {
			continue
		}
		section = append(section, line)
	}
	section = append(section, "", res)
	out := append([]string{}, lines[:start+1]...)
	out = append(out, section...)
	if end < len(lines) {
		out = append(out, lines[end:]...)
	}
	return strings.Join(out, "\n")
}

func hasResolution(body string) bool {
	const heading = "## 关闭结论"
	lines := strings.Split(body, "\n")
	start := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == heading {
			start = i
			break
		}
	}
	if start < 0 {
		return false
	}
	for _, line := range lines[start+1:] {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "## ") {
			break
		}
		if t == "" || strings.HasPrefix(t, "（done/wontfix") || strings.HasPrefix(t, "(done/wontfix") {
			continue
		}
		return true
	}
	return false
}

func renderIndex(issues []issue) string {
	var b strings.Builder
	b.WriteString("<!-- 由 tools/issue 生成,不要手改;运行 go run ./tools/issue board 更新 -->\n\n")
	b.WriteString("# Issue 索引\n\n")
	b.WriteString("> 本地执行队列。状态说明:open / in-progress / blocked / done / wontfix。\n")
	b.WriteString("> 流程见 [文档系统](../README.md);看板见 [BOARD](BOARD.md)。\n\n")
	b.WriteString("## Open\n\n")
	writeIssueTable(&b, filterStatus(issues, "open"))
	b.WriteString("\n## In Progress\n\n")
	writeIssueTable(&b, filterStatus(issues, "in-progress"))
	b.WriteString("\n## Blocked\n\n")
	writeIssueTable(&b, filterStatus(issues, "blocked"))
	b.WriteString("\n## Done(最近 30 天)\n\n")
	writeIssueTable(&b, recent(issues, "done"))
	b.WriteString("\n## Wontfix(最近 30 天)\n\n")
	writeIssueTable(&b, recent(issues, "wontfix"))
	b.WriteString("\n## 维护\n\n")
	b.WriteString("- `make issue-new TITLE=... KIND=... PRIORITY=... AREA=...`\n")
	b.WriteString("- `make issue-list` / `make issue-close ID=1 RESOLUTION=...`\n")
	b.WriteString("- `make issues` 重新生成此页与看板;`make issue-check` 校验\n")
	return b.String()
}

func writeIssueTable(b *strings.Builder, rows []issue) {
	if len(rows) == 0 {
		b.WriteString("（无）\n")
		return
	}
	b.WriteString("| ID | 优先级 | 领域 | 标题 | 负责人 | 更新 |\n")
	b.WriteString("|---|---|---|---|---|---|\n")
	for _, it := range rows {
		fmt.Fprintf(b, "| [%s](%s) | %s | %s | %s | %s | %s |\n",
			it.ID, filepath.Base(it.Path), it.Priority, strings.Join(it.Areas, ", "),
			it.Title, strings.Join(it.Owners, ", "), it.Updated)
	}
}

func renderBoard(issues []issue) string {
	var b strings.Builder
	b.WriteString("<!-- 由 tools/issue 生成,不要手改;运行 go run ./tools/issue board 更新 -->\n\n")
	b.WriteString("# Issue 看板\n\n")
	b.WriteString("> 索引见 [INDEX](INDEX.md)。\n\n")
	writeBoardSection(&b, "Open", filterStatus(issues, "open"), false)
	writeBoardSection(&b, "In Progress", filterStatus(issues, "in-progress"), false)
	writeBoardSection(&b, "Blocked", filterStatus(issues, "blocked"), false)
	writeBoardSection(&b, "Done(最近 30 天)", recent(issues, "done"), true)
	writeBoardSection(&b, "Wontfix(最近 30 天)", recent(issues, "wontfix"), true)
	return strings.TrimRight(b.String(), "\n") + "\n"
}

func writeBoardSection(b *strings.Builder, title string, rows []issue, done bool) {
	fmt.Fprintf(b, "## %s\n\n", title)
	if len(rows) == 0 {
		b.WriteString("（无）\n\n")
		return
	}
	mark := "[ ]"
	if done {
		mark = "[x]"
	}
	for _, it := range rows {
		fmt.Fprintf(b, "- %s #%s %s (%s)\n", mark, strings.TrimPrefix(it.ID, "issue-"),
			it.Title, it.Priority)
	}
	b.WriteString("\n")
}

func filterStatus(issues []issue, status string) []issue {
	var out []issue
	for _, it := range issues {
		if it.Status == status {
			out = append(out, it)
		}
	}
	return out
}

func recent(issues []issue, status string) []issue {
	cutoff := time.Now().AddDate(0, 0, -30).Format("2006-01-02")
	var out []issue
	for _, it := range issues {
		if it.Status != status {
			continue
		}
		if it.Closed == "" || it.Closed >= cutoff {
			out = append(out, it)
		}
	}
	return out
}

func splitFrontmatter(text string) (fields, string, error) {
	lines := strings.Split(text, "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "---" {
		return nil, "", errors.New("缺少 frontmatter(首行必须是 ---)")
	}
	out := fields{}
	end := -1
	for i, line := range lines[1:] {
		if strings.TrimSpace(line) == "---" {
			end = i + 1
			break
		}
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			return nil, "", fmt.Errorf("frontmatter 行格式错误: %q", line)
		}
		out[strings.TrimSpace(key)] = strings.Trim(strings.TrimSpace(value), `"'`)
	}
	if end < 0 {
		return nil, "", errors.New("frontmatter 没有结束的 ---")
	}
	return out, strings.Join(lines[end+1:], "\n"), nil
}

type fields map[string]string

func (f fields) one(key string) string { return strings.TrimSpace(f[key]) }
func (f fields) list(key string) []string {
	raw := strings.TrimSpace(f[key])
	raw = strings.TrimPrefix(raw, "[")
	raw = strings.TrimSuffix(raw, "]")
	return splitList(raw)
}

func splitList(raw string) []string {
	raw = strings.TrimSpace(raw)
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

func slugify(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = slugPattern.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 48 {
		s = strings.TrimRight(s[:48], "-")
	}
	return s
}

func normalizeID(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimPrefix(raw, "#")
	raw = strings.TrimPrefix(raw, "issue-")
	raw = strings.TrimLeft(raw, "0")
	if raw == "" {
		raw = "0"
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return "", fmt.Errorf("id %q 不合法", raw)
	}
	return fmt.Sprintf("issue-%04d", n), nil
}

func issueNumber(id string) (int, error) {
	m := issueIDPattern.FindStringSubmatch(id)
	if m == nil {
		return 0, fmt.Errorf("id %q 不合法", id)
	}
	return strconv.Atoi(m[1])
}

func priorityRank(p string) int {
	switch p {
	case "P0":
		return 0
	case "P1":
		return 1
	case "P2":
		return 2
	case "P3":
		return 3
	}
	return 9
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func rel(root, path string) string {
	r, err := filepath.Rel(root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(r)
}
