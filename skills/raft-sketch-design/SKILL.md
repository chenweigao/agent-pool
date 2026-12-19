---
name: raft-sketch-design
description: >-
  Apply the Raft Sketch & Pixel Systems Design System across web UIs, technical blogs,
  interactive labs, operational dashboards (e.g. agent-pool-monitor), Rough.js hand-drawn
  technical diagrams (Architect-Restrained Outer-B + Card-A), and 1200x630 social OG cards.
  Use when designing or styling interfaces, generating architecture SVGs, building monitor
  consoles, or aligning visual tokens across repositories.
---

# Skill: Raft Sketch & Pixel Systems Design System (`raft-sketch-design` v1.0)

A restrained, tactile visual system pairing **warm architectural drafting paper (`#fdfbf5`)**, **editorial charcoal ink (`#141111`)**, **pixel micro-marks**, and **deterministic Rough.js hand-drawn SVG diagrams (Outer-B + Card-A)**.

Designed to work identically across three surfaces:
1. **Editorial & Knowledge Sites** (documentation, long-form technical writing, interactive labs)
2. **Operational Consoles & Dashboards** (dense multi-pane monitors such as `agent-pool-monitor`)
3. **Publication-Grade Technical Diagrams & OG Cards** (reproducible SVG figures and `1200×630` social previews)

Canonical assets bundled with this skill:
- Machine-readable W3C DTCG tokens: `tokens/raft-sketch.tokens.json`
- Drop-in CSS variables & `.raft-frame-double` double-line frame helper: `tokens/raft-sketch.css`
- Portable deterministic SVG post-processor (**Outer-B + Card-A**): `scripts/sketchify-svg.ts`
- Live double hand-drawn border visual specimen: `assets/outer-b-card-a-specimen.svg`

---

## 1. Core Aesthetic Principles (Restraint First)

1. **Drafting Board, Not Neon Toy**: Use warm paper (`#fdfbf5`) over a subtle `18px` dot-grid canvas (`#ffffff` / dark `#151412`). Color is strictly semantic, never decorative gradient noise.
2. **Shadow Budget (Anti-Stacking Rule)**: Hard offset shadows (`2px 2px 0 #141111`, `4px 4px 0 #141111`) are reserved for **at most 2 structural layers** (e.g., Hero frame + primary CTA button, or floating modal). Inner inputs, nested cards, tables, and secondary icon buttons stay **flat with crisp `1px–1.5px` ink borders** (`--raft-seam` / `--raft-line`).
3. **Flat Pastel Fills Under Dense Text**: Follow D2 `--sketch` readability — never put cross-hatching or busy textures behind CJK or monospace code/metrics. Pair soft pastel fills (`*-soft`) with high-contrast semantic inks (`*-ink`).
4. **Yellow Surface Contrast Invariant**: Any text or icon placed on `--raft-yellow` (`#f8d848`) **must always use warm black (`#141111`)** in **both** light and dark modes (never inherit `--raft-ink` which turns pale `#f4efe4` in dark mode).
5. **Tailwind v4 Dark Mode Rule**: When using Tailwind CSS v4 with class-based dark mode, always declare `@custom-variant dark (&:where(.dark, .dark *));` so manual `.dark` toggling works independently of OS `prefers-color-scheme`.

---

## 2. UI Color, Surface & Motion Tokens

Import `tokens/raft-sketch.css` directly (or read `tokens/raft-sketch.tokens.json`).

### Ink & Surface Palette

| Role | Light Mode | Dark Mode (Warm Charcoal) | Usage |
|---|---|---|---|
| Canvas | `#ffffff` | `#151412` | Viewport base beneath `18px` dot grid |
| Paper | `#fdfbf5` | `#1e1c19` | Cards, article frames, diagram plates, OG cards |
| Muted Fill | `#f5f3ec` | `#272420` | Inputs, code blocks, inset telemetry panels |
| Primary Ink | `#141111` | `#f4efe4` | Headings, body text, strong borders |
| Soft Ink | `rgba(20,17,17,0.76)` | `rgba(244,239,228,0.78)` | Secondary prose & descriptions |
| Muted Ink | `rgba(20,17,17,0.64)` | `rgba(244,239,228,0.58)` | Metadata, timestamps, axis ticks |
| Seam / Hairline | `0.34` / `0.14` alpha | `0.24` / `0.12` alpha | Structural dividers & table grids |
| Dot Grid | `rgba(20,17,17,0.09)` | `rgba(244,239,228,0.08)` | `radial-gradient(var(--raft-dot) 1px, transparent 1px)` |

### 6-Color Semantic Sticker Palette

| Semantic Slot | Solid | Soft Fill (Light) | High-Contrast Ink (Light / Dark) | Systems & Dashboard Semantics |
|---|---|---|---|---|
| **Yellow** | `#f8d848` | `#fef8db` | `#141111` / `#141111` (on yellow) | Focal highlight, active tab, `FIG. N` badge, primary CTA |
| **Cyan** | `#5ccfe6` | `#e6f8fc` | `#1d6a96` / `#5ccfe6` | Forward data flow, tensor/memory path, active workers |
| **Lime** | `#a6df62` | `#effbe1` | `#166534` / `#a6df62` | Success, accepted tokens, cache hit, passed gates |
| **Lavender** | `#c9b6f4` | `#f4effd` | `#5b3ea8` / `#c9b6f4` | Attention / KV state, shared memory, pool metadata |
| **Orange** | `#f5a962` | `#fef1e3` | `#9a3412` / `#f5a962` | Compute routing, backward pass, queued / retrying |
| **Coral** | `#f07a6e` | `#fdece9` | `#b91c1c` / `#f07a6e` | Bottlenecks, bubbles, outliers, failed / tripped |

### Typography, Radii & Motion

- **Sans**: `"Space Grotesk", "PingFang SC", "Hiragino Sans GB", "Noto Sans CJK SC", system-ui, sans-serif` (self-host `Space Grotesk` 400/500/600/700 where possible).
- **Mono**: `"Space Mono", "JetBrains Mono", ui-monospace, "SF Mono", Menlo, Consolas, monospace` (use `tabular-nums` for all live counters, latencies, and cost columns).
- **Radii**: `4px` sticker · `6px` chip · `8px` control · `10px` card · `12px` shell.
- **Motion**: `cubic-bezier(0.16, 1, 0.3, 1)` (`ease-settle`, fast-then-decelerate) at `120ms` / `220ms` / `320ms`. Respect `prefers-reduced-motion`.

---

## 3. Technical Diagram Standard (`Architect-Restrained · Outer-B + Card-A`)

For architecture figures, system pipelines, Roofline plots, and mechanism diagrams:

### Canvas & Zero-Shadow Double-Border Spec

- **ViewBox**: `viewBox="0 0 1200 <H>"` (`H` in `560–780`) so `13–14px` annotations remain crisp in standard reading columns.
- **Paper Plate**: `#fdfbf5` fill + `24px` dot grid (`#141111`, `opacity="0.08"`).
- **Zero Drop Shadows**: **Never** use `<feDropShadow>` or `+3px/+4px` black offset shadow rectangles on diagrams (the post-processor automatically strips them).
- **Two-Tier Hand-Drawn Borders** (generated deterministically by `scripts/sketchify-svg.ts` via Rough.js):

| Tier | Rough.js Recipe | Visual Effect |
|---|---|---|
| **Outer Plate (Scheme B · Editorial Fountain-Pen)** | Primary: `roughness: 0.44, bowing: 0.65, preserveVertices: true, strokeWidth >= 1.6` + Ghost on **same contour**: `roughness: 1.18, bowing: 1.45, maxRandomnessOffset: 2.0, strokeWidth: 0.85, strokeOpacity: 0.48, preserveVertices: false` | Crisp locked corners with organic whisper-ink companion stroke |
| **Major Structural Cards (Scheme A · Excalidraw Native Overlapping Multi-Stroke)** | `disableMultiStroke: false, roughness: 0.86, bowing: 0.94, maxRandomnessOffset: 1.6, preserveVertices: false, strokeWidth <= 1.45` | Two natural weaving pen passes along the exact same contour — zero mechanical parallel-rail look |
| **Small Badges / Pills / Dashed Sub-Boxes** | `roughness: 0.28, bowing: 0.42, disableMultiStroke: true, preserveVertices: true` | Tight single stroke that never crowds small CJK/mono labels |
| **Connectors & Rounded Orthogonal Paths** | `roughness: 0.62, bowing: 1.05, disableMultiStroke: true, preserveVertices: true` | Organic flow line preserving `stroke-dasharray` |
| **Open-V Hand-Drawn Arrows** | `roughness: 0.42, bowing: 0.35, L=9.5px, ±26°` | Replaces rigid solid triangle `<marker>` arrowheads |
| **Dividers & Fork Dots** | `roughness: 0.28–0.42, bowing: 0.35–0.50, disableMultiStroke: true` | Clean branch junctions |

### Diagram Craft Rules

1. **Draw Mechanisms, Not Text Card Walls**: Visualize actual geometry (2D tensor matrices, Roofline axes, proportional memory bars, multi-lane timelines, fan-out topologies).
2. **Header Strip**: Top-left rounded badge `FIG. N` (`#f8d848` fill + `#141111` stroke) + concise bilingual title + 1-line subtitle. No promotional watermarks.
3. **Routing Corridors**: Reserve `>= 32px` blank channels for cross-module connectors; use rounded orthogonal corners (`Q` radius `10–12px`) and single-trunk fork dots when fanning out. Connectors must **never** cross text labels or unrelated card borders.
4. **Dark-Badge CSS Anti-Trap**: SVG class `fill` rules override element `fill="..."` attributes. Always define explicit light text classes (e.g. `.t-head-w { fill: #ffffff; }`, `.t-badge-y { fill: #f8d848; }`) for dark `#141111` headers/pills.
5. **One-Pass Sketchify + Visual QA**: Never run `sketchify-svg.ts` twice on an already sketched SVG; always re-run from the clean geometric master, then render and visually inspect at `1440px`:

```bash
node --experimental-strip-types ~/.gemini/config/skills/raft-sketch-design/scripts/sketchify-svg.ts \
  /tmp/figure-clean.svg ./images/figure.svg --seed=101

rsvg-convert -w 1440 ./images/figure.svg -o /tmp/figure.png
```

---

## 4. Social / OG Card Standard (`1200×630`)

For shareable social previews (articles, tool launches, interactive labs):
- Outer warm drafting card (`#fdfbf5`, `20px` dot grid) with double ink frame (outer `2.5px` + inset `1px` ghost frame).
- Top `#f8d848` header bar (`82px` height) with `1.5px` bottom ink border, crisp pixel brand mark on the left, category/series pill on the right.
- CJK/ASCII width-aware title wrapping (`Space Grotesk` / `Noto Sans CJK SC`, max 2–3 lines) + 2-line muted description + bottom metadata bar (`tags`, `site domain`, `date/badge`).
- Render via `sharp(Buffer.from(svg)).png()` at build time (install `fonts-noto-cjk` in Linux CI containers for CJK glyph coverage).

---

## 5. Operational Dashboard & Monitor Adaptation (e.g., `agent-pool-monitor`)

When applying Raft Sketch to high-density live consoles:
- **3-Pane Workspace**: Compact left rail (active pools + host health), warm-paper main telemetry canvas (KPI strip, 15m SVG throughput sparklines, cascading route/quota bars, dense task table), and slide-over inspector drawer (live `.stream.log` tail + copyable CLI commands).
- **Density Discipline**: Keep table rows and status chips flat (`1px` `--raft-hairline` / `--raft-seam`); use `--raft-shadow-sm` only on primary action buttons and selected pool cards.
- **Status Mapping**: `running` → Cyan (`--raft-cyan-soft` / `--raft-blue-ink`), `done` → Lime (`--raft-lime-soft` / `--raft-green-ink`), `queued/retry` → Orange (`--raft-orange-soft` / `--raft-amber-ink`), `failed/tripped` → Coral (`--raft-coral-soft` / `--raft-red-ink`), `pinned/active` → Yellow (`--raft-yellow` / `#141111`).
