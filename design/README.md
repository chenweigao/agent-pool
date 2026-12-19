# Agent Pool Design Tokens (`Raft Sketch & Pixel Systems`)

`agent-pool` (and its live telemetry console `agent-pool-monitor`) ships with the **Raft Sketch & Pixel Systems** design token bundle so dashboards, HTML reports, social preview cards, and README architecture diagrams share one cohesive open-source visual identity.

## Bundled Files

- `raft-sketch.tokens.json` — Canonical **W3C Design Tokens (DTCG)** specification (Light/Dark drafting-paper colors, semantic status inks, typography, radii, shadows, motion, and Rough.js `Outer-B + Card-A` double hand-drawn diagram stroke parameters).
- `raft-sketch.css` — Zero-dependency CSS variables (`:root` + `.dark` / `html.dark`) and `.raft-frame-double` editorial double-line utility consumed by `agent-pool-monitor` and standalone HTML reports.
- `outer-b-card-a-specimen.svg` — Visual specimen of the **Outer-B + Card-A** double hand-drawn border system (zero drop shadows).
- `agent-pool-architecture.svg` — System architecture diagram rendered with the exact Outer-B + Card-A double-line standard.

![Outer-B + Card-A Double Hand-Drawn Border Specimen](./outer-b-card-a-specimen.svg)

## Companion Agent Skill

For full UI restraint guidelines, `Outer-B + Card-A` hand-drawn SVG diagram generation (`sketchify-svg.ts`), and `1200×630` OG card recipes, install or reference the companion **`raft-sketch-design`** skill.

## Status Semantic Mapping (Monitor & Reports)

| Pool / Task State | Surface Token | Text Ink Token |
|---|---|---|
| Active / Running | `--raft-cyan-soft` | `--raft-blue-ink` |
| Passed / Done | `--raft-lime-soft` | `--raft-green-ink` |
| Queued / Retrying | `--raft-orange-soft` | `--raft-amber-ink` |
| Failed / Tripped / Stale | `--raft-coral-soft` | `--raft-red-ink` |
| Selected / Highlight CTA | `--raft-yellow` | `#141111` (always warm black) |
