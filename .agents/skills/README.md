# Skills

三组可复用的 Agent Skills,把文档系统和开发流程从 linkx 中抽象出来。技能遵循
Agent Skills 的 `SKILL.md` 格式,正文与资源都在各自目录内。

| Skill | 何时触发 |
|---|---|
| `docs-system` | 建立/重构/审计/迁移文档;frontmatter、索引、ADR/plan/reference 分层 |
| `local-issues` | 没有 remote 时用仓库内 Markdown 跟踪多步工作;issue 状态机与关闭记录 |
| `dev-pipeline` | 从分类、plan/ADR、issue、实现、检查、评审到收尾的端到端编排 |

依赖关系:

```
dev-pipeline
  ├─ docs-system
  └─ local-issues
```

`dev-pipeline` 是编排层;只做文档或只做 issue 时单独用前两个即可。

## 目录

```
.agents/skills/
  docs-system/
    SKILL.md
    references/{model,templates,audit}.md
    scripts/docsgen/main.go
  local-issues/
    SKILL.md
    references/{lifecycle,templates}.md
    scripts/issue/main.go
  dev-pipeline/
    SKILL.md
    references/checklist.md
```

`scripts/` 是随技能分发的单文件 Go 工具,只用标准库;在目标项目根运行:

```bash
go run "$SKILL_DIR/scripts/docsgen/main.go" -check
go run "$SKILL_DIR/scripts/issue/main.go" check
```

工具按 `docs/` 或 `go.mod` 向上识别项目根,所以可以复制到其他项目使用。

## 安装到全局(所有项目)

```bash
make skills-install     # 安装/更新到 ~/.config/opencode/skills
make skills-check       # 确认全局副本与仓库一致
```

等价的原始命令:

```bash
mkdir -p ~/.config/opencode/skills
cp -R .agents/skills/docs-system \
      .agents/skills/local-issues \
      .agents/skills/dev-pipeline \
      ~/.config/opencode/skills/
```

仓库里的 `.agents/skills/` 是**版本化源**,全局目录是给其他项目/agent 使用的
副本;改完 skill 后跑一次 `make skills-install`。

其他 agent(Claude Code 等)如果使用同一套 `SKILL.md` 约定,复制到对应的
skills 目录即可;脚本不依赖 OpenCode 专有 API。

## 维护

- 本仓库的 `tools/docsgen`、`tools/issue` 是参考实现;技能里的
  `scripts/*/main.go` 是随技能分发的副本;
- 改工具时同步复制:
  `cp tools/docsgen/main.go .agents/skills/docs-system/scripts/docsgen/main.go`、
  `cp tools/issue/main.go .agents/skills/local-issues/scripts/issue/main.go`;
- 两份实现保持一致,用 `go test ./tools/...` 和上面的 `-check` 验证。

## 初始化一个新项目

1. 复制所需 skill 到目标项目的 `.agents/skills/`(或全局);
2. 建 `docs/` 目录与 `docs/README.md`(可用 docs-system 的模板);
3. 把 `scripts/docsgen` / `scripts/issue` 复制到目标项目 `tools/`;
4. 加 Make 目标:`docs`、`docs-check`、`issue-*`、`check`;
5. 在 CI 里跑 `docs-check` + `issue-check`。
