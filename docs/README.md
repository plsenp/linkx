# linkx 文档系统

> 最后核对:2026-12-04。索引在 [`INDEX.md`](INDEX.md),由 `tools/docsgen` 生成。

这套文档按 **GitHub Issue 的阅读模型**组织:一个条目只回答一个问题,带状态、
标签和负责人;入口是过滤器式的索引,不是一篇长文。

## 先按角色进入

| 角色 | 入口 |
|---|---|
| 接手 / 改代码 | [`start/developer.md`](start/developer.md) |
| 运维 / 排障 | [`start/operator.md`](start/operator.md) |
| 外部接入(OA/SDK) | [`start/integrator.md`](start/integrator.md) |
| 产品 / 管理 | [`start/product.md`](start/product.md) |

## 目录与类型

```
docs/
  INDEX.md                  # 自动生成,不手改
  start/                    # 四类角色的导航页
  overview/                 # 给新人的总览(architecture/message-lifecycle/glossary)
  reference/                # 当前事实,随代码更新
  runbooks/                 # 照着做的操作手册
  adr/                      # 架构决策记录,一个决策一篇
  plans/                    # 未实施/进行中的计划
  archive/                  # 历史快照与重写前原文,默认不读
```

| 目录 | frontmatter `type` | 用途 |
|---|---|---|
| `start/` | `start` | 角色入口,只做导航 |
| `overview/` | `overview` | 架构、消息生命周期、术语 |
| `reference/` | `reference` | 协议、模块事实、配置、数据模型 |
| `runbooks/` | `runbook` | 部署、告警、排障、演练 |
| `adr/` | `adr` | 决策:背景 / 决定 / 后果 |
| `plans/` | `plan` | 未实施:目标 / 验收 / 关闭条件 |
| `archive/` | `archive` | 历史快照,不再追代码 |

## Frontmatter

每篇条目必须以 frontmatter 开头:

```yaml
---
id: sequencer-invariants
title: 定序不变量
type: reference
status: active
area: sequencer
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sequencer-operations, storage-schema
---
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | 是 | 全局唯一,小写字母/数字/连字符 |
| `title` | 是 | 中文标题 |
| `type` | 是 | 与目录一致(见上表) |
| `status` | 是 | `draft` / `active` / `deprecated` / `archived` |
| `area` | 是 | 逗号分隔,如 `gateway, ingress` |
| `owners` | 是 | 逗号分隔的 GitHub/花名 |
| `updated` | 是 | `YYYY-MM-DD` |
| `review_after` | 否 | 到期复核日期;建议 +6 个月 |
| `related` | 否 | 其他条目的 `id` |

## 每篇的形状

```md
# 标题

> TL;DR:三行以内说清结论。
> 适用:版本/范围 ｜ 负责人:xxx ｜ 最后核对:YYYY-MM-DD

## 结论

## 细节与证据

## 怎么验证

## 相关
```

规则:

1. **先结论,后细节。** 读者 30 秒内要能判断“是不是我要的”。
2. **一篇一个问题。** 超过约 200 行就拆;总览只放链接,不复制细节。
3. **事实与过程分开。** 讨论放 PR/Issue,文档只写结论;历史原文进 `archive/`。
4. **ADR 固定四段:** `Context / Decision / Consequences / Alternatives`。
5. **Plan 必须有:** 目标、非目标、验收标准、关闭条件、当前状态。
6. **不重复。** 同一事实只在一个 reference 里出现,其他位置链接过去。

## 生成与校验

```bash
make docs                        # 重新生成 docs/INDEX.md
make docs-check                  # CI:frontmatter + 链接 + 索引一致性
go run ./tools/docsgen -area sequencer   # 只看一个领域
```

`make ci` 会跑 `docs-check`。新增/删除/改 frontmatter 后必须重新生成索引。

## 新增与归档

1. 按类型选目录,复制上面的模板;
2. 填 `id` / `title` / `status` / `area` / `owners` / `updated`;
3. 在 `related` 里连到相关条目;
4. 跑 `go run ./tools/docsgen`,检查索引;
5. 归档:把 `status` 改为 `archived`,文件移到 `archive/`,日期加入标题或目录;
6. 旧路径至少保留一个版本的迁移 stub,下个版本再删。

## 与根 README 的关系

根 [`README.md`](../README.md) 是**项目首页**:定位、架构图、快速启动、角色入口。
它不再承载协议细节、业务规则、运维手册 —— 那些都在 `docs/` 的条目里。
