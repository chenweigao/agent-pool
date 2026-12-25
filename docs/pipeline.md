# Verified pipelines

Run on a trusted POSIX host with Git, Python 3.11+ and the explicitly selected worker CLI. The coordinator accepts a local JSON specification. Commands, paths, hooks and state are trusted operator inputs. An isolated Git checkout does not restrict what a process can access on the host. Use a separate OS sandbox for untrusted programs. Keep state outside source repositories.

## Minimal example

Replace the checkout, model route, tests and estimates before running. The example assumes a Python project whose tests run in a clean checkout.

```json
{
  "objective": "Fix rounding at the quota boundary and preserve existing behavior",
  "concurrency": 4,
  "redteam": 2,
  "review_retries": 2,
  "repairs": 2,
  "budget": {
    "routes": [{"model": "kimi/example/model"}],
    "cutoff_pct": 90,
    "reserve_pct": 10,
    "max_age_s": 900,
    "cost_pct": {"edit": 0.4, "review": 0.1, "repair": 0.3}
  },
  "repos": {
    "service": {
      "repo_dir": "/path/to/service",
      "base": "origin/main",
      "groups": [
        {"id": "rounding", "paths": ["src/limits.py", "tests/test_limits.py"], "priority": 10, "kind": "fix"}
      ],
      "correctness_cmd": "python3 -m unittest tests.test_limits",
      "final_gate_cmd": "python3 -m unittest discover"
    }
  }
}
```

```sh
agent-pool pipeline plan --spec pipeline.json
agent-pool pipeline run --spec pipeline.json --state /path/to/private/run
agent-pool pipeline report --state /path/to/private/run
```

Use the same run command after interruption. A process lock prevents two coordinators using the same run directory. Workers run under the existing pool CLI. The coordinator blocks on child exit, checks the terminal report and stores one result per task. A supervisor can start it in the background and notify on exit. There is no status polling. A crash before a result is persisted may require an attempt to run again. Only completed receipts can be reused.

- Use `paths` for one task per file, `include` for patterns matched against tracked paths and grouped by directory, or `groups` for related files. Optional group fields are `id`, `goal`, `priority` and `kind`. Priority sorts highest first. Exact duplicates collapse. Overlaps and conflicting IDs stop planning. Use `forbidden_paths` to exclude benchmarks, fixtures and generated files.
- Each repo base resolves to a commit. Append disjoint work to an unpublished run and run it again to include late arrivals. Changed repositories repeat the gate on the whole combination. A change to an existing assignment, policy, gate or resolved base requires a new state directory. A deferred run may change its budget.
- Empty or expired quota data, authentication errors and exhausted budgets defer new work. Each ordered route can have an explicit `provider` ledger key and a `stages` list. Configure only authorized models. Use a fresh provider sync or an accurate `quota calibrate` observation. Estimates in percentage points control batch admission across pipelines sharing `AGENT_POOL_STATE` (default `~/.local/state/agent-pool`). Estimates cannot enforce exact billing limits. Legacy runs do not take reservations. Up to the cutoff, the last reserve points remain available to review and repair. Optional ISO `deadline` and `duration_s` estimates keyed by edit, repair and review adjust concurrency to remaining time.
- Review requires two or more separate read-only workers seeing the complete diff. Each returns `verdict`, `critical`, `major` and `summary`. PASS with a nonempty issue list fails. Only incomplete or transient review attempts are retried. An explicit rejection feeds back to the next candidate, which must independently pass all checks and reviews. Maximum two repair rounds.
- Optional `counterexample_cmd` reads a reviewer-supplied JSON value on stdin. Exit 0 means the invariant holds, 1 means reproduced failure. Only a case that passed on the base, failed on the rejected patch and passed on the accepted revision is retained after the repository gate. Review text is never executed. Future runs with the same repository and verifier replay saved cases. Keep verifier code outside the edit scope.
- Optional `benchmark_cmd` prints a final JSON line such as `{"metric":20,"unit":"ms","anchors":{"p99":27},"details":{"sha256":"fixture-digest"}}`. Set `benchmark_repeats`, `higher_is_better`, `min_improvement_pct` and `max_anchor_regression_pct` as needed. Candidates, repairs and the combined tree repeat the benchmark. Keep units, semantic digest and anchor set stable.
- If integration fails, the coordinator verifies progressively larger subsets in priority order and records held IDs. This costs extra gate runs. The optional top-level `cross_gate_cmd` sees combined trees at `POOL_REPO_<name>` before any publication. A partial batch cannot publish. A completed, gated batch defaults to local manifests and combined patches under `gates/<name>/`. Exit 2 means partial or deferred. Exceptions block delivery and leave diagnostics in `events.jsonl`.
- To publish, explicitly configure a new `branch` and a `publish` argv array per repository. The trusted publisher runs in the source repository and receives JSON on stdin with branch, base, tree, head and an idempotency key. It must push that exact head, create or reuse its review, and print JSON with the matching `head` and HTTPS `url`. A missing acknowledgement stops automatic replay. Check the forge and reconcile the actual head and URL using `record`. Publication across repositories is sequential and cannot be atomic. No automatic merge or deployment.

## Outcome accounting

```sh
agent-pool pipeline record --state /path/to/private/run --evidence observed.json
```

Supply observed fields only. An example evidence file is `{"quota_points":12.5,"mrs":{"service":{"head":"<actual commit>","url":"https://example.org/requests/42","status":"merged","regressed":false}}}`. Provide attributable quota points for the whole run. Only supply `regressed` after a post-merge observation. The monitor reads up to ten recent aggregate receipts. Missing denominators are unknown. The fix count covers groups declared as fixes that passed repository gates. Recovery counts initially rejected tasks that later passed the repository gate. Benchmark ranges describe independent repository measurements and are never summed.

## Tool-first edits and acceptance

Use a deterministic fixer when one is available. Edit workers only see groups with remaining issues. Reviewers still receive the full diff against the original base, including mechanical changes. Add the following fields to a repository in the example above. Adjust the file names and command paths for the checkout. Install tools outside it.

```json
{
  "autofix": {
    "fix": ["ruff", "check", "--no-cache", "--fix-only", "--", "{paths}"],
    "check": ["ruff", "check", "--no-cache", "src/limits.py", "tests/test_limits.py"]
  },
  "final_gate_cmd": "ruff check --no-cache . && python3 -m unittest discover",
  "checks": [
    {"name": "affected", "argv": ["/opt/checks/affected"], "mode": "strict"},
    {"name": "typecheck", "argv": ["/opt/checks/types"], "mode": "no_regression", "retries": 1}
  ]
}
```

The fixer runs in an isolated checkout of the pinned base. The literal `{paths}` expands to the assignment's tracked files. Use a fixer that exits zero on successful operation even when diagnostics remain. A check exit of 0 with a diff skips the model edit. Exit 1 sends residual work to an admitted worker with the local patch already applied. Other failures stop the run. An unchanged, clean group has no release candidate and holds publication. Scope, anti-cheat checks, verification, two independent reviews and final gates still apply. Keep ordinary gates mandatory. Use only authorized routes in `budget.routes`. A review-only route can complete a fully mechanical edit.

Use the optional top-level `worker_retries` (0 by default, at most 2) for timeouts, network failures, process crashes and invalid output. Each retry reserves capacity and writes a separate receipt. Review retries and substantive repairs have their own limits. A scope violation, test failure or negative verdict cannot be retried as an infrastructure error.

### Measurement contract

Provide trusted executables outside the edit scope. Each runs in the checkout and writes **one** JSON object on stdout. A measurement exits 0 when collection completed, including when it found issues. Reserve exit 75 for temporary infrastructure failures. Only that code and timeouts allow an explicit per-check retry (0 to 2). Send tool logs to stderr. Propagate collection and parser errors as nonzero exits. An example result follows.

```json
{"tests":{"limits.test_floor":"passed","limits.test_cap":"failed"},"diagnostics":["src/limits.py|return-value|limit()"]}
```

- `strict` is the default. Require at least one measured test, all passed, with no diagnostics. Use the final gate for commands that only return an exit status.
- Use `no_regression` only for explicitly approved baseline debt. The coordinator runs the same command on the pinned base and the candidate. Preserve every test ID. A failure or skip must have the same ID and outcome on the base. A pass is always an improvement over either. Extra diagnostics fail even when overall totals match. Use stable identifiers including check, file and symbol or test parameter. Preserve repeated diagnostics. Diagnostic-only measurements may use `"tests":{}`.
- A malformed, incomplete or changed measurement blocks the batch. Keep check inputs, runtime, dependency versions and discovery scope fixed across checkouts. The runner cannot detect a dishonest adapter that emits an incomplete result on both sides. Evidence is stored under the gate directory. Checks repeat before branch creation. Supply the original trusted `--spec` when using standalone `land` on a manifest with structured checks.

### Delivery and receipts

Default output stays local. Keep using `publish` for review requests. Only with explicit permission to update an existing branch directly, configure `"branch":"tasks/fix-limits"` and `"push":{"remote":"origin","target":"main"}` instead of a publisher. The new local branch must be distinct from the target. The destination must match the pinned base. An update requires a reviewed direct child of that base and a matching read-back. If a response is lost, resume checks the remote head without resending. Investigate any mismatch before a new run. No deployment or automatic merge is involved.

Read `pipeline report --state DIR` first. `tools` counts group outcomes. `workers` counts terminal worker receipts by stage and admitted route, including retries and separating checkpoint hits. Interrupted work without a receipt and coordinator model cost are outside these totals. Missing token counts yield `null`. `checks` points to evidence. `reason`, `exceptions` and `held_ids` identify blockers. `delivery` includes the exact head and any confirmation. `pushed` counts confirmed direct updates separately from `published` review requests.
