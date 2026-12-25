---
name: agent-pool
description: >-
  Run high-concurrency (10-100+) headless agent worker pools via `agent-pool` supporting
  Kimi Code (`kimi`) and Qoder CLI (`qodercli`), with cascading multi-provider failover,
  zero-backoff local retry proxy, detached git worktree isolation, anti-cheat verification,
  organizational memory, and Raft Sketch live monitoring.
---

# Skill: High-Concurrency Agent Pool (`agent-pool`)

Orchestrate **10–100+ parallel headless workers** on **Kimi Code (`kimi`)** or **Qoder CLI (`qodercli`)** using `scripts/agent_pool.py`, bypassing session concurrency ceilings and config-file lock contention.

## Wait for completion without polling

- Before launching a background batch, chain dependent stages on process exit or completion events. Arrange one final notification for the whole batch. If events are unavailable, use a blocking wait or a single check at the agreed deadline.
- After launch, let the parent session go idle. Do not repeatedly run `agent-pool status`, read logs or reports, refresh the dashboard, or schedule recurring wakeups. The dashboard can keep refreshing independently.
- If the user asks for progress, take one snapshot. If a failure or safety alert needs intervention, investigate it promptly. Resume waiting after handling the request or alert.
- At completion, check the exit status, final `pool_report.json` and required gates. Report once, separating new successes, skips, failures and unfinished work. A deadline alone does not establish completion.

## Core Commands

```bash
# Check backend availability and model aliases
python3 scripts/agent_pool.py models
python3 scripts/agent_pool.py doctor --backend all

# Run a cascading multi-provider batch from a JSON/JSONL manifest
python3 scripts/agent_pool.py run \
  --model-pool "kimi/openai/gpt-4.1,kimi/anthropic/claude-sonnet-4,qoder/auto" \
  --pool-strategy cascade \
  --bucket-max-tasks "qoder/auto=120" \
  --tasks /tmp/tasks.json \
  --concurrency 32 \
  --memory ~/.config/agent-pool/memory.jsonl \
  --report /tmp/pool_report.json

# Isolated parallel code-editing with git worktrees, anti-cheat & verify feedback loop
python3 scripts/agent_pool.py run \
  --backend kimi --model openai/gpt-4.1 \
  --tasks /tmp/fix_tasks.json \
  --worktree auto --patch-dir /tmp/patches \
  --forbidden-paths "testdata/golden/**" \
  --anti-cheat \
  --verify-cmd 'pytest -q tests/focused' \
  --concurrency 16 --report /tmp/fix_report.json

# One progress snapshot on request or when investigating an alert
python3 scripts/agent_pool.py status --report /tmp/pool_report.json

# Retry failures and merge reports after the batch finishes
python3 scripts/agent_pool.py retry --report /tmp/pool_report.json --in-place --concurrency 16
python3 scripts/agent_pool.py merge --report /tmp/wave1.json --report /tmp/wave1.retry.json --dedup --out /tmp/merged.json

# Organizational memory compounding loop
python3 scripts/agent_pool.py memory ingest --store ~/.config/agent-pool/memory.jsonl --verdicts /tmp/verified.json --repo-dir /path/to/repo
python3 scripts/agent_pool.py memory digest --store ~/.config/agent-pool/memory.jsonl --agents-md-snippet --out /tmp/memory_digest.md

# Launch live Raft Sketch telemetry dashboard
python3 monitor/monitor.py --host 127.0.0.1 --port 8130
```

## Key Reliability & Isolation Mechanics

1. **Zero-Backoff Local Transparent Retry Proxy**: Loopback `127.0.0.1` proxy absorbs transient `429` bursts at 0ms backoff, sniffs SSE/JSON token usage, and fails fast on `402` / `QUOTA_EXHAUSTED`.
2. **Per-Bucket Cascading Failover & Quota Auto-Switch**: Each `(backend, model)` gets an independent `AdaptiveConcurrencyGate`, circuit breaker (`--bucket-fail-threshold`), optional cap (`--bucket-max-tasks`), and 90% cross-pool quota auto-switch via `scripts/quota_ledger.py`.
3. **Zero Config Lock Contention & CPU Thread Caps**: Each worker runs in a `0700` temp config directory with `OMP/MKL/OPENBLAS/TORCH_NUM_THREADS=2`, `RAYON_NUM_THREADS=4`, `GOMAXPROCS=4` injected by default.
4. **Worktree + Anti-Cheat + Feedback Retry**: `--worktree auto` isolates edits, `--allowed-paths` / `--forbidden-paths` enforce file ownership, `--anti-cheat` blocks test skips & lint suppressions, and failed verification feeds `<previous_attempt_feedback>` into the next attempt.

## UI & Design System (`Raft Sketch & Pixel Systems`)

`agent-pool` and `monitor/` standardize on the **Raft Sketch** design token system bundled in `design/` and `skills/raft-sketch-design/`:

- **W3C DTCG Tokens**: `design/raft-sketch.tokens.json`
- **CSS Variables + `.raft-frame-double`**: `design/raft-sketch.css`
- **Double Hand-Drawn Technical Diagrams (`Outer-B + Card-A`)**: `skills/raft-sketch-design/scripts/sketchify-svg.ts` & `design/outer-b-card-a-specimen.svg`

## Verified delivery

- Keep the scripts together. A resume requires a success receipt for the same normalized task, resolved Git commit, verification policy, output and patch bytes. Legacy outputs alone are cache misses. Use isolated clones for repositories with shared `core.worktree`.
- For a tournament, use `agent-pool evolve --spec arena.json` with explicit model routes, a repository, base, name, objective, target paths, correctness and benchmark commands. Benchmarks print a final JSON object with a numeric `metric` and optional numeric `anchors`. Use `details.sha256` for a semantic output digest.
- A ranked candidate needs at least two complete independent PASS votes with empty critical and major arrays. Missing reviews and serious objections block delivery. Retry infrastructure failures separately. Only the accepted finalist gets a winner patch and a manifest.
- `agent-pool land --manifest manifest.json --branch feat/result --final-gate-cmd 'make test' --report-out result.json` validates the reviewed tree in a disposable, independent checkout and creates a new local branch. An existing branch stops delivery. Use trusted manifests and shell commands only.

## Resumable pipelines

For multi-repository batches, follow [the pipeline guide](docs/pipeline.md). Preview ownership and capacity with `agent-pool pipeline plan --spec pipeline.json`. Run once with `agent-pool pipeline run --spec pipeline.json --state /path/to/private/run`. Use a process-exit notification and rerun the same command only for recovery or added work. Report deferred, blocked, rejected, held and gated tasks separately. Only use an explicit, authorized publisher. Record measured usage and observed merge outcomes with `pipeline record`.

For mechanical changes, start with the [tool-first recipe](docs/pipeline.md#tool-first-edits-and-acceptance). Use scoped deterministic fixes before assigning residual work. Keep independent reviews and strict final gates. Compare known failures by identity only with explicit approval. Configure bounded retries for transient failures. Read the terminal report first and inspect raw artifacts only for exceptions. Never infer spend from missing telemetry. Use direct push only for an explicitly authorized destination.
