<div align="center">

# Agent Pool · High-Concurrency Headless Agent Orchestrator

**Run 10–100+ parallel headless coding & audit agents without config lock storms, rate-limit backoff waste, or merge conflicts — paired with a live Raft Sketch telemetry dashboard and open-source design token system.**

[English](./README.md) · [简体中文](./README_ZH.md) · [Agent Skill](./SKILL.md) · [Raft Sketch Design System](./skills/raft-sketch-design/README.md)

[![CI](https://img.shields.io/github/actions/workflow/status/chenweigao/agent-pool/ci.yml?branch=main&style=flat-square&label=CI&labelColor=141111)](https://github.com/chenweigao/agent-pool/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-f8d848.svg?style=flat-square&labelColor=141111)](./LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-5ccfe6.svg?style=flat-square&labelColor=141111)](#quick-start)
[![Design Tokens: W3C DTCG](https://img.shields.io/badge/Tokens-W3C%20DTCG-a6df62.svg?style=flat-square&labelColor=141111)](./design/raft-sketch.tokens.json)

</div>

![Agent Pool High-Concurrency Orchestration Architecture](./docs/images/agent-pool-architecture.svg)

---

## Why Agent Pool?

Interactive agent sessions (IDE chats, ACP threads, desktop tabs) are great for 1–5 tasks, but break down when you need to **audit 400 production files, run independent adversarial code reviews, or fan out 30 isolated bug fixes in parallel**:

- **Config-file lock contention**: Launching 30 CLI workers against shared `~/.kimi-code` or `~/.qoder` state corrupts sessions or stalls on locks.
- **Exponential backoff waste**: A single burst of HTTP `429` traps built-in CLI retry loops in 16s–32s sleeps while quota on other providers sits idle.
- **CPU thread storms**: Parallel workers spawning default OpenMP / Rayon / Go runtimes can push high-core machines past `load average 200+`.
- **Silent agent cheating & merge drift**: Unconstrained fixers edit overlapping files, add `@pytest.mark.skip` / `# noqa`, or repeat yesterday's false positives.

**Agent Pool** solves all four at the orchestration layer in pure Python stdlib (zero heavy runtime dependencies) and ships with **two companion artifacts**:
1. **`monitor/`** — Zero-CDN live 3-pane telemetry console (`/proc` auto-discovery, 15m SVG throughput sparklines, quota bars, `.stream.log` tail).
2. **`skills/raft-sketch-design/`** — Portable **Raft Sketch & Pixel Systems** design token kit (W3C DTCG JSON, CSS variables, and deterministic Rough.js **Outer-B + Card-A** double hand-drawn SVG diagram CLI).

---

## Core Capabilities

| Layer | Capability | How It Works |
|---|---|---|
| **Isolation** | 10–100+ lock-free workers | Per-worker `0700` temp config homes + automatic CPU thread caps (`OMP/MKL/OPENBLAS/TORCH=2`, `RAYON=4`, `GOMAXPROCS=4`) |
| **Routing** | Cascade & parallel pools | Per-`(backend, model)` AIMD gate, circuit breaker (`--bucket-fail-threshold`), task caps (`--bucket-max-tasks`), 90% cross-pool quota ledger |
| **Network** | 0ms-backoff local retry proxy | Loopback `127.0.0.1` streaming proxy absorbs transient `429` bursts immediately, fails fast on `402` / `QUOTA_EXHAUSTED`, and sniffs SSE token usage |
| **Code Editing** | Worktrees + Anti-Cheat verify | Detached `--worktree auto`, disjoint `--allowed-paths` / `--forbidden-paths`, blocks added test skips & lint suppressions, feeds `<previous_attempt_feedback>` back into retries, exports clean `.patch` files |
| **Memory** | Compounding Org Memory | `memory ingest` harvests confirmed patterns & false positives into JSONL; injects `<organizational_memory>` into future waves; suppresses stale FPs (never on git-modified files); `memory digest` emits lint rules & `AGENTS.md` snippets |
| **Observability** | Live Raft Sketch Monitor | `monitor/monitor.py` discovers active pools via `/proc`, tails 5s heartbeat `pool_report.json` + `.stream.log`, renders 15m SVG sparklines in Light & Dark modes |

---

## Quick Start

The [verified pipeline guide](docs/pipeline.md) covers goal-driven file grouping, quota reservations, independent review, bounded repair, resumable gates and outcome accounting.

### Install (One-Line, Zero Python Dependencies)

```bash
uv tool install git+https://github.com/chenweigao/agent-pool
# or: pipx install git+https://github.com/chenweigao/agent-pool
# or from a local checkout: pip install --no-deps .
```

This exposes three CLI entry points: `agent-pool`, `agent-pool-delta`, and `agent-pool-monitor`. (Direct checkout scripts `python3 scripts/agent_pool.py` and `python3 monitor/monitor.py` also continue to work without installation.)

### Requirements

- Python `3.11+` (zero external Python dependencies for core CLI & monitor; `pytest` for tests)
- One or more supported headless agent CLIs (`kimi` / `qodercli`)
- *(Optional, for hand-drawn SVGs)* Node.js `22.6+`, `roughjs`, and `rsvg-convert`

### 1. Probe & Check Environment

```bash
agent-pool doctor --backend all
agent-pool models
```

### 2. Run a High-Concurrency Read-Only Audit Wave

```bash
agent-pool run \
  --model-pool "kimi/openai/gpt-4.1,kimi/anthropic/claude-sonnet-4,qoder/auto" \
  --pool-strategy cascade \
  --bucket-max-tasks "qoder/auto=120" \
  --mode readonly \
  --output-mode json-array \
  --tasks /tmp/tasks.json \
  --concurrency 32 \
  --memory ~/.config/agent-pool/memory.jsonl \
  --report /tmp/pool_report.json
```

### 3. Fan Out Isolated Parallel Fixes (Worktree + Anti-Cheat + Verify Loop)

```bash
agent-pool run \
  --backend kimi --model openai/gpt-4.1 \
  --tasks /tmp/fix_tasks.json \
  --worktree auto --patch-dir /tmp/patches \
  --forbidden-paths "testdata/golden/**" \
  --anti-cheat \
  --verify-cmd 'pytest -q tests/focused' \
  --concurrency 16 \
  --report /tmp/fix_report.json
```

### 4. Retry, Merge, Deduplicate & Compound Memory

```bash
agent-pool status --report /tmp/pool_report.json
agent-pool retry --report /tmp/pool_report.json --in-place --concurrency 16
agent-pool merge \
  --report /tmp/pool_report.json \
  --dedup \
  --memory ~/.config/agent-pool/memory.jsonl \
  --repo-dir /path/to/repo \
  --suppress-known-fp \
  --out /tmp/clean_findings.json

# Harvest Wave-2 review verdicts & synthesize AGENTS.md guardrails
agent-pool memory ingest --store ~/.config/agent-pool/memory.jsonl --verdicts /tmp/verified.json --repo-dir /path/to/repo
agent-pool memory digest --store ~/.config/agent-pool/memory.jsonl --agents-md-snippet --out /tmp/memory_digest.md
```

### 5. Launch the Live Raft Sketch Monitor

```bash
agent-pool-monitor --host 127.0.0.1 --port 8130
# Open http://127.0.0.1:8130/
```

---

## Live Raft Sketch Monitor

Zero-CDN 3-pane telemetry console (`monitor/monitor.py` + `monitor/ui.html`) featuring `/proc` auto-discovery, 15-minute throughput & concurrency SVG sparklines, 90% cascade quota bars, and a slide-out task inspector with live `.stream.log` tailing — built on the **Raft Sketch** Warm Architectural Paper (Light) and Warm Charcoal Drafting Board (Dark) themes:

### V3 process discovery and completion events

The Linux monitor recognizes the CLI, v3 wrappers and Python `agent_pool.py run` children. `retry` is tracked by its output report, not its input. To preserve short pipeline/tournament waves when no dashboard is open, set `AGENT_POOL_MONITOR_HISTORY=1` on the coordinator. The monitor and workers must use the same local `AGENT_POOL_STATE` directory. Only register trusted reports on a private monitor; history includes ordinary task-detail and log access.

```sh
agent-pool-watch status /path/to/wave/pool_report.json
agent-pool-watch register /path/to/wave/pool_report.json
# Optional: run once per batch, from a separate supervisor on Linux (pidfd).
agent-pool-watch watch --pid "$coordinator_pid" --cwd "$coordinator_dir" \
  --receipt "$coordinator_dir/final.json" --run-id "$unique_batch_id" --thread "$T3CODE_THREAD_ID"
```

`watch` requires a running coordinator with the specified working directory and an authenticated `t3` CLI. It submits one fixed message to the existing thread on exit. A receipt is **not** a passing gate. No worker output, prompt or shell command is included in the message. This is a thread notification, not a native T3 task card. To expose aggregate progress in T3, add the `status` command to the project's scripts. Notifications are claimed once per thread and run ID; check `notifications/` under the state directory for failed or unconfirmed delivery before manually retrying. A delivery marked `submitted` is not proof that the receiving thread completed its work.

### Light Mode · Warm Architectural Paper
![Agent Pool Live Raft Sketch Monitor — Light Mode](./docs/images/monitor-light.png)

### Dark Mode · Warm Charcoal Drafting Board
![Agent Pool Live Raft Sketch Monitor — Dark Mode](./docs/images/monitor-dark.png)

---

## Raft Sketch & Pixel Systems Design System (`Outer-B + Card-A`)

This repository co-releases our open-source **Raft Sketch** design token system — powering the live monitor UI, interactive engineering labs, `1200×630` social OG cards, and every architecture diagram in this repo:

![Raft Sketch Double Hand-Drawn Border Specimen (Outer-B + Card-A)](./skills/raft-sketch-design/assets/outer-b-card-a-specimen.svg)

### Design Highlights

- **Warm Architectural Paper & Charcoal Dark Board**: `#fdfbf5` paper over an `18px` dot grid (`#ffffff` light / `#151412` warm charcoal dark) with WCAG AA+ semantic inks and mandatory warm-black text (`#141111`) on `#f8d848` yellow highlights.
- **Outer-B + Card-A Double Hand-Drawn Borders (Zero Drop Shadows)**:
  - **Outer Plate (Scheme B · Editorial Fountain-Pen)**: locked-corner primary stroke (`roughness: 0.44`) + same-contour whisper-ink companion stroke (`0.85px / 48%`, `roughness: 1.18`).
  - **Major Structural Cards (Scheme A · Excalidraw Native Overlapping Multi-Stroke)**: two weaving pen passes along the identical contour (`disableMultiStroke: false`, `roughness: 0.86`, `bowing: 0.94`) — zero mechanical parallel-rail look.
  - **HTML/CSS Counterpart**: `.raft-frame-double` in [`design/raft-sketch.css`](./design/raft-sketch.css).
- **W3C DTCG Single Source of Truth**: [`design/raft-sketch.tokens.json`](./design/raft-sketch.tokens.json)
- **Portable Cross-Agent Skill**: Copy or symlink [`skills/raft-sketch-design/`](./skills/raft-sketch-design/) into `~/.agents/skills/`, `~/.claude/skills/`, or `~/.codex/skills/`.

---

## Repository Layout

```text
.
├── README.md                         # English overview
├── README_ZH.md                      # 简体中文说明
├── SKILL.md                          # Agent Skill for agent-pool orchestration
├── pyproject.toml                    # Zero-dependency PEP 621 packaging & CLI entry points
├── LICENSE                           # MIT License
├── scripts/
│   ├── agent_pool.py                 # Core orchestrator, AIMD scheduler & 0ms retry proxy
│   ├── quota_ledger.py               # Atomic cross-pool quota ledger (90% auto-switch)
│   └── agent_pool_delta.py           # Incremental multi-repo diff audit generator
├── monitor/
│   ├── monitor.py                    # /proc auto-discovery & HTTP telemetry server
│   ├── ui.html                       # Raft Sketch 3-Pane live monitor UI (light & dark)
│   └── ctl.sh                        # Optional systemd --user service helper
├── design/                           # Self-contained Raft Sketch token bundle
├── skills/raft-sketch-design/        # Portable Agent Skill + Outer-B/Card-A sketchify CLI
├── docs/images/                      # Hand-drawn Outer-B + Card-A architecture figures
└── tests/
    ├── test_agent_pool.py            # CLI unit tests
    └── test_monitor.py               # Monitor scaling & pagination tests
```

## Development & Testing

```bash
OMP_NUM_THREADS=1 pytest -q tests/test_agent_pool.py
```

## License

MIT — see [LICENSE](./LICENSE).
