"""Benchmark candidate patches against one pinned baseline and review finalists."""

from __future__ import annotations

import fnmatch
import json
import math
import os
import re
import statistics
import subprocess
from datetime import datetime
from pathlib import Path

if __package__:
    from . import delivery as d
else:
    import delivery as d


def measure(root, spec):
    samples, anchors = [], {}
    env = dict(os.environ, **spec.get("env", {}))
    for i in range(int(spec.get("benchmark_repeats", 3))):
        text = subprocess.check_output(
            spec["benchmark_cmd"],
            shell=True,
            cwd=root,
            env=env,
            text=True,
            timeout=spec.get("eval_timeout", 300),
        )
        if spec.get("metric_regex"):
            obj = {"metric": float(re.search(spec["metric_regex"], text)[1])}
        else:
            obj = json.loads(text.strip().splitlines()[-1])
        metric = float(obj["metric"])
        points = obj.get("anchors", {})
        if not math.isfinite(metric) or any(not math.isfinite(v) for v in points.values()):
            raise ValueError("Nonfinite benchmark")
        if i and (
            set(points) != set(anchors)
            or obj.get("unit") != unit
            or obj.get("details", {}).get("sha256") != checksum
        ):
            raise ValueError("Inconsistent benchmark samples")
        unit = obj.get("unit")
        checksum = obj.get("details", {}).get("sha256")
        samples.append(metric)
        for k, v in points.items():
            anchors.setdefault(k, []).append(v)
    if not samples:
        raise ValueError("Missing benchmark samples")
    return dict(
        metric=statistics.median(samples),
        samples=samples,
        unit=unit,
        anchors={k: statistics.median(v) for k, v in anchors.items()},
        details=obj.get("details", {}),
    )


def score(root, cfg, baseline=None):
    subprocess.run(
        cfg["correctness_cmd"],
        cwd=root,
        shell=True,
        check=True,
        timeout=cfg.get("eval_timeout", 300),
        env=dict(os.environ, **cfg.get("env", {})),
    )
    if not cfg.get("benchmark_cmd"):
        return {}
    result = measure(root, cfg)
    if baseline is None:
        return result
    if (
        baseline["unit"] != result["unit"]
        or baseline["metric"] == 0
        or baseline["details"].get("sha256") != result["details"].get("sha256")
        or set(baseline["anchors"]) != set(result["anchors"])
    ):
        raise ValueError("Incomparable benchmark")
    direction = 1 if cfg.get("higher_is_better") else -1
    for key, value in baseline["anchors"].items():
        delta = direction * (result["anchors"][key] - value)
        if delta < -abs(value) * cfg.get("max_anchor_regression_pct", 1.5) / 100:
            raise ValueError(f"Regression in {key}")
    gain = direction * 100 * (result["metric"] - baseline["metric"]) / abs(baseline["metric"])
    if gain < cfg.get("min_improvement_pct", 5):
        raise ValueError(f"Gain too small: {gain}")
    return dict(result, gain_pct=gain, pareto_ok=True)


def edit_task(tid, cfg, folder, goal, paths):
    return dict(
        id=tid,
        cwd=cfg["repo_dir"],
        mode="yolo",
        worktree="auto",
        worktree_base=cfg["base"],
        prompt=goal
        + "\nOnly edit these paths: "
        + json.dumps(paths)
        + ". Do not commit or publish. Preserve contracts, tests, and benchmark inputs.",
        allowed_paths=paths,
        forbidden_paths=cfg.get("forbidden_paths", []),
        anti_cheat=True,
        patch_dir=str(folder / "patches"),
        verify_cmd=cfg.get("worker_verify_cmd"),
        min_chars=1,
        timeout=cfg.get("worker_timeout", 1200),
        idle_timeout=cfg.get("idle_timeout", 300),
    )


def evaluate(task, row, cfg, baseline):
    patch = Path(task["patch_dir"]) / (task["id"] + ".patch")
    if not row.get("ok") or row.get("patch") != str(patch) or patch.is_symlink():
        raise ValueError(row.get("error_kind") or "Missing verified patch")
    sha = d.sha(patch)
    with d.checkout(cfg["repo_dir"], cfg["base"]) as root:
        d.git(root, "apply", "--index", "--whitespace=error-all", str(patch))
        tree = d.git(root, "write-tree")
        files = d.git(root, "diff", "--cached", "--name-only", "--no-renames").splitlines()
        if not files or any(
            not any(fnmatch.fnmatchcase(f, pat) for pat in task["allowed_paths"])
            or any(fnmatch.fnmatchcase(f, pat) for pat in task["forbidden_paths"])
            for f in files
        ):
            raise ValueError("Unexpected file scope")
        measures = score(root, cfg, baseline)
        if d.git(root, "write-tree") != tree or d.git(root, "diff", "--name-only") or sha != d.sha(patch):
            raise ValueError("Candidate changed during evaluation")
    return dict(
        id=task["id"],
        goal=cfg["objective"],
        repo_dir=cfg["repo_dir"],
        base=cfg["base"],
        patch=str(patch),
        patch_path=str(patch),
        sha256=sha,
        files=files,
        verified=True,
        ok=True,
        qualified=True,
        **measures,
    )


def tournament(cfg, out, runner=d.run_pool):
    if int(cfg.get("redteam", 2)) < 2:
        raise ValueError("Two or more reviews are required")
    if not re.fullmatch(r"[\w.-]+", cfg["name"]) or not cfg.get("benchmark_cmd") or not cfg["target_paths"]:
        raise ValueError("Specify a safe arena name, benchmark and target paths")
    cfg = dict(cfg, base=d.resolve(cfg["repo_dir"], cfg["base"]))
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise ValueError("Use an empty tournament directory")
    with d.checkout(cfg["repo_dir"], cfg["base"]) as root:
        baseline = score(root, cfg)
    hypotheses = cfg.get("hypotheses") or ["algorithmic complexity", "data layout", "avoid redundant work"]
    candidates, results = [], []
    for gen in range(1, int(cfg.get("generations", 1)) + 1):
        folder = out / f"gen_{gen}"
        tasks = []
        for i in range(int(cfg.get("candidates", 6))):
            tid = f"ev_{cfg['name']}_g{gen}_c{i + 1:02d}"
            goal = (
                f"{cfg['objective']}\n{cfg.get('extra_rules', '')}\n{cfg.get('semantics_rule', '')}\n"
                f"Try {hypotheses[i % len(hypotheses)]}. Baseline: {baseline['metric']}. "
                f"Targeted test: {cfg.get('worker_gate_cmd', cfg['correctness_cmd'])}. "
                f"Benchmark: {cfg.get('worker_benchmark_cmd', cfg['benchmark_cmd'])}."
            )
            if candidates:
                goal += "\nPrior candidate for reference only. Start from the base.\n" + d.read(
                    candidates[0]["patch"]
                )
            tasks.append(edit_task(tid, cfg, folder, goal, cfg.get("allowed_paths") or cfg["target_paths"]))
        rows = runner(folder, tasks, cfg)
        for t in tasks:
            try:
                item = evaluate(t, rows[t["id"]], cfg, baseline)
                candidates.append(item)
            except (ValueError, OSError, subprocess.SubprocessError) as exc:
                item = dict(id=t["id"], ok=False, qualified=False, error=str(exc))
            results.append(item)
        candidates.sort(key=lambda e: -e["gain_pct"])
    finalists = candidates[:2]
    d.review(out / "redteam", finalists, cfg, runner)
    champion = next((e for e in finalists if e["status"] == "accepted"), None)
    if champion:
        dest = out / "winner.patch"
        dest.write_bytes(Path(champion["patch"]).read_bytes())
        if d.sha(dest) != champion["sha256"]:
            dest.unlink()
            raise ValueError("Winner changed")
        d.save(
            out / "manifest.json",
            dict(
                repo_dir=cfg["repo_dir"],
                base=cfg["base"],
                redteam=cfg.get("redteam", 2),
                entries=[champion],
            ),
        )
    report = dict(
        arena=cfg["name"],
        repo_dir=cfg["repo_dir"],
        base=cfg["base"],
        baseline=baseline,
        results=results,
        survivors=[e["id"] for e in candidates],
        champion=champion,
        redteam={e["id"]: list(e["votes"].values()) for e in finalists},
    )
    d.save(out / "tournament_report.json", report)
    lines = [
        f"# {cfg['name']}",
        f"Baseline {baseline['metric']}",
        "Winner " + (champion["id"] if champion else "none"),
    ]
    for e in candidates:
        lines.append(f"- {e['id']} | {e['gain_pct']:+.2f}% | {e.get('status', 'not reviewed')}")
    (out / "DOSSIER.md").write_text("\n\n".join(lines) + "\n")
    return report


def register(sub):
    p = sub.add_parser("evolve", help="Benchmark and independently review performance candidates")
    p.add_argument("--spec", required=True)
    p.add_argument("--out-dir")
    p.add_argument("--model-pool")
    p.add_argument("--auto-land", action="store_true", help="Create a local branch for an approved winner")
    for name in ("generations", "candidates", "redteam", "repeats", "concurrency", "timeout"):
        p.add_argument("--" + name, type=int)
    p.add_argument("--min-improvement-pct", type=float)
    p.add_argument("--quota-switch-pct", type=float)
    p.set_defaults(func=cmd_evolve)


def cmd_evolve(args):
    cfg = d.load(args.spec)
    for name in (
        "generations",
        "candidates",
        "redteam",
        "model_pool",
        "concurrency",
        "quota_switch_pct",
        "min_improvement_pct",
        "timeout",
        "repeats",
    ):
        value = getattr(args, name)
        if value is not None:
            cfg[{"timeout": "worker_timeout", "repeats": "benchmark_repeats"}.get(name, name)] = value
    cfg["repo_dir"] = str(Path(cfg["repo_dir"]).expanduser().resolve())
    default = Path.home() / ".local/state/agent-pool/dossiers" / datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    out = Path(args.out_dir or default).resolve()
    result = tournament(cfg, out)
    if args.auto_land:
        if not result["champion"]:
            raise SystemExit("No approved winner")
        receipt = d.land(cfg["repo_dir"], result["base"], [result["champion"]], cfg, out)
        d.save(out / "land_report.json", receipt)
    print(out / "tournament_report.json")
