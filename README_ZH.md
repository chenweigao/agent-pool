<div align="center">

# Agent Pool · 高并发无头 Agent 编排池与 Raft Sketch 设计系统

**用纯 Python 标准库稳定驱动 10–100+ 并发无头编码 / 审计 Agent——彻底消除配置锁冲突、429 退避浪费、CPU 线程踩踏与改代码冲突；内置 Raft Sketch 实时监控台并联合开源整套双层手绘设计 Token 体系。**

[English](./README.md) · [简体中文](./README_ZH.md) · [Agent Skill](./SKILL.md) · [Raft Sketch 设计系统](./skills/raft-sketch-design/README.md)

[![CI](https://img.shields.io/github/actions/workflow/status/chenweigao/agent-pool/ci.yml?branch=main&style=flat-square&label=CI&labelColor=141111)](https://github.com/chenweigao/agent-pool/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-f8d848.svg?style=flat-square&labelColor=141111)](./LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-5ccfe6.svg?style=flat-square&labelColor=141111)](#快速上手)
[![Design Tokens: W3C DTCG](https://img.shields.io/badge/Tokens-W3C%20DTCG-a6df62.svg?style=flat-square&labelColor=141111)](./design/raft-sketch.tokens.json)

</div>

![Agent Pool High-Concurrency Orchestration Architecture](./docs/images/agent-pool-architecture.svg)

---

## 为什么做 Agent Pool？

日常交互式 Agent 对话适合 1–5 个重量级任务，但当你需要**一次扫描 400 个生产源码文件、做大批量独立对抗式 Code Review、或并行扇出 30 个互不冲突的修复任务**时，原生 CLI 与会话模型会遇到四个硬瓶颈：

1. **配置目录锁竞争**：并发拉起数十个 `kimi` / `qodercli` 进程读写同一份本地状态，极易触发锁超时或会话损坏。
2. **429 指数退避吞吐腰斩**：上游短暂限流把单个 Worker 拖进 16s–32s 死等，无法及时切到健康通道。
3. **高核宿主机线程风暴**：数十个子进程各自拉起默认 OpenMP / Rayon / Go 线程，瞬间把机器负载打爆。
4. **并发改代码踩踏与“作弊式通过”**：缺乏文件所有权隔离，或模型通过加 `@skip` / `# noqa` 敷衍单测，并且每次新扫描都在重复踩昨天的误报坑。

**Agent Pool** 在编排层一次解决上述全部问题，并同步开源两套伴生资产：
- **`monitor/`**：零外链 CDN 的 **Raft Sketch 3-Pane 实时监控台**（`/proc` 自动发现活跃池、15 分钟吞吐 SVG 趋势线、配额余量条、`.stream.log` 实时尾部查看）。
- **`skills/raft-sketch-design/`**：可直接跨项目、跨 Agent 复用的 **Raft Sketch & Pixel Systems** 设计系统（W3C DTCG JSON、CSS 变量、以及 **外 B + 内 A** 确定性 Rough.js 双层手绘 SVG 后处理 CLI）。

---

## 核心特性

- **10–100+ 无锁隔离并发**：每个 Worker 运行在独立 `0700` 临时配置目录，退出/中断即清理；默认注入 `OMP/MKL/OPENBLAS/TORCH=2`、`RAYON=4`、`GOMAXPROCS=4` 防止高核宿主机线程踩踏。
- **多通道级联切换与工作窃取（`--model-pool`）**：按 `(backend, model)` 独立维护 AIMD 并发门控、连续失败熔断（`--bucket-fail-threshold`）、单桶任务上限（`--bucket-max-tasks`）及跨池 90% 配额自动切换账本（`scripts/quota_ledger.py`）。
- **0ms 退避本地透明重试代理**：在 `127.0.0.1` 回环代理瞬态 `429` 限流（零指数退避等待），遇到 `402` / `QUOTA_EXHAUSTED` 立即快速失败切换通道，并实时嗅探 SSE/JSON Token 消耗。
- **Worktree 隔离 + 防作弊验证闭环**：`--worktree auto` 为每个修改任务创建独立 detached git worktree，配合 `--allowed-paths` / `--forbidden-paths` 严格约束文件所有权、`--anti-cheat` 拦截新增跳过单测/屏蔽 Lint 行，验证失败自动把 `<previous_attempt_feedback>` 注入下一轮重试并导出干净 `.patch`。
- **可复利的组织记忆（`agent-pool memory`）**：回收确认缺陷、误报与构建坑点至 JSONL；下一波自动注入 `<organizational_memory>`；合并阶段按 Git 变更感知抑制历史误报（已修改文件绝不抑制）；`memory digest` 一键提炼确定性 Lint 规则与 `AGENTS.md` 片段。

---

## 快速上手

[流水线操作指南](docs/pipeline.md)介绍如何按目标拆分任务、预留复审额度、带反例修复、断点续跑、增量合流和核算收益。

### 一行安装（零第三方 Python 依赖）

```bash
uv tool install git+https://github.com/chenweigao/agent-pool
# or: pipx install git+https://github.com/chenweigao/agent-pool
# 或本地源码安装：pip install --no-deps .
```

安装后直接提供三个命令行入口：`agent-pool`、`agent-pool-delta`、`agent-pool-monitor`。（在仓库目录内仍可继续直接运行 `python3 scripts/agent_pool.py` 与 `python3 monitor/monitor.py`。）

```bash
# 1. 环境自检与模型别名查看
agent-pool doctor --backend all
agent-pool models

# 2. 高并发只读审计（级联多通道 + 组织记忆注入）
agent-pool run \
  --model-pool "kimi/openai/gpt-4.1,kimi/anthropic/claude-sonnet-4,qoder/auto" \
  --pool-strategy cascade \
  --mode readonly \
  --output-mode json-array \
  --tasks /tmp/tasks.json \
  --concurrency 32 \
  --memory ~/.config/agent-pool/memory.jsonl \
  --report /tmp/pool_report.json

# 3. 隔离并行代码修复（独立 Worktree + 防作弊 + 反馈重试）
agent-pool run \
  --backend kimi --model openai/gpt-4.1 \
  --tasks /tmp/fix_tasks.json \
  --worktree auto --patch-dir /tmp/patches \
  --forbidden-paths "testdata/golden/**" \
  --anti-cheat \
  --verify-cmd 'pytest -q tests/focused' \
  --concurrency 16 \
  --report /tmp/fix_report.json

# 4. 启动 Raft Sketch 实时监控台
agent-pool-monitor --host 127.0.0.1 --port 8130
# 浏览器访问 http://127.0.0.1:8130/
```

---

## 实时 Raft Sketch 监控台预览

零外链 CDN 的三栏式实时遥测控制台（`monitor/monitor.py` + `monitor/ui.html`），原生支持 `/proc` 活跃池自动发现、15 分钟吞吐与并发 SVG 趋势线、90% 级联配额水位条，以及右侧任务明细与 `.stream.log` 实时日志检查抽屉，内置 **Raft Sketch** 亮色纸面与深色炭黑绘图板双主题：

### 亮色模式 · Warm Architectural Paper
![Agent Pool 实时 Raft Sketch 监控台 — 亮色模式](./docs/images/monitor-light.png)

### 深色模式 · Warm Charcoal Drafting Board
![Agent Pool 实时 Raft Sketch 监控台 — 深色模式](./docs/images/monitor-dark.png)

---

## 联合开源：Raft Sketch 设计系统与双层手绘线规范（外 B + 内 A）

本仓库同步开源用于博客、交互实验室、运维监控台与技术架构图的 **Raft Sketch & Pixel Systems** 设计规范：

![Raft Sketch Double Hand-Drawn Border Specimen (Outer-B + Card-A)](./skills/raft-sketch-design/assets/outer-b-card-a-specimen.svg)

- **外画框方案 B（轻重双笔触）**：主笔锁拐角（`roughness: 0.44`）保版面端正 + 同轮廓叠加 `0.85px / 48%` 淡墨伴随笔触（`roughness: 1.18`），彻底抛弃黑色硬偏移阴影块。
- **内主卡片方案 A（Excalidraw 原生同轮廓交织双笔）**：沿同一轮廓自然交错两遍墨线（`disableMultiStroke: false, roughness: 0.86, bowing: 0.94`），杜绝机械平行双轨感。
- **即插即用资产**：
  - W3C DTCG 规范 Token：[design/raft-sketch.tokens.json](./design/raft-sketch.tokens.json)
  - 零依赖 CSS 变量 + `.raft-frame-double` 双线外框类：[design/raft-sketch.css](./design/raft-sketch.css)
  - 跨 Agent Skill 与 Rough.js CLI：[skills/raft-sketch-design/](./skills/raft-sketch-design/)

---

## 运行测试

```bash
OMP_NUM_THREADS=1 pytest -q tests/test_agent_pool.py
```

## 开源协议

MIT License — 详见 [LICENSE](./LICENSE)。
