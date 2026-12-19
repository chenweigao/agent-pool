# Raft Sketch & Pixel Systems Design System (`raft-sketch-design`)

A restrained, tactile design token system and portable Agent Skill for **technical documentation, AI/systems blogs, interactive labs, operational dashboards (like `agent-pool-monitor`), and deterministic Rough.js hand-drawn technical diagrams**.

一套克制、温润、高可读性的 **Raft 手绘草稿纸 × 像素标识 × 学术工程图版** 设计系统与跨 Agent Skill，适用于技术博客、交互实验室、运维监控台（如 `agent-pool-monitor`）以及可复现的 Rough.js 双层手绘边框架构图（**外 B + 内 A · 零阴影**）。

![Raft Sketch Double Hand-Drawn Border Specimen (Outer-B + Card-A)](./assets/outer-b-card-a-specimen.svg)

---

## What's Included / 包含内容

| Path | Description |
|---|---|
| `SKILL.md` | Cross-agent Skill spec (compatible with Antigravity, Claude Code, Codex, Kimi Code, Qoder, and Agent Skills standard) |
| `tokens/raft-sketch.tokens.json` | Machine-readable **W3C Design Tokens (DTCG)** source of truth (Light/Dark colors, semantic inks, typography, radii, shadows, motion, Rough.js Outer-B/Card-A diagram strokes, OG card specs) |
| `tokens/raft-sketch.css` | Zero-dependency drop-in CSS custom properties (`:root` + `.dark` / `html.dark` + dot-paper canvas, `.raft-frame-double` double-line editorial frame, tactile CTA utilities) |
| `scripts/sketchify-svg.ts` | Standalone deterministic Rough.js SVG post-processor implementing **Outer-B (Editorial Fountain-Pen)** + **Card-A (Excalidraw Overlapping Multi-Stroke)** double hand-drawn borders with zero drop shadows |
| `assets/outer-b-card-a-specimen.svg` | Live rendered specimen demonstrating Outer-B + Card-A double hand-drawn ink strokes & 6-color semantic sticker palette |

---

## Quick Start / 快速使用

### 1. Drop-In CSS Tokens

```html
<link rel="stylesheet" href="./tokens/raft-sketch.css" />
<body class="raft-dot-canvas">
  <button class="raft-btn-primary">Launch Run</button>
</body>
```

Toggle dark mode by adding `.dark` to `<html>` (or `data-theme="dark"`).

### 2. Deterministic Hand-Drawn Technical SVGs (Outer-B + Card-A)

Requires Node.js >= 22.6 (`--experimental-strip-types`) and `roughjs` installed in your project (`npm i -D roughjs`):

```bash
node --experimental-strip-types scripts/sketchify-svg.ts \
  ./draft-clean.svg ./output-sketch.svg --seed=101

# Visual QA at 1440px
rsvg-convert -w 1440 ./output-sketch.svg -o /tmp/preview.png
```

### 3. Install as an Agent Skill

Copy or symlink this directory into your agent's skills directory:

```bash
ln -s /path/to/raft-sketch-design ~/.agents/skills/raft-sketch-design
ln -s /path/to/raft-sketch-design ~/.claude/skills/raft-sketch-design
ln -s /path/to/raft-sketch-design ~/.codex/skills/raft-sketch-design
```

---

## Design Highlights

- **Warm Drafting Paper**: `#fdfbf5` paper over `18px` dot grid (`#ffffff` light / `#151412` warm charcoal dark).
- **6-Color Semantic Sticker Palette**: Sunshine Yellow `#f8d848`, Cyan `#5ccfe6`, Lime `#a6df62`, Lavender `#c9b6f4`, Amber `#f5a962`, Coral `#f07a6e` — paired with WCAG AA+ semantic inks.
- **Outer-B + Card-A Hand-Drawn Borders**: Outer canvas frame uses locked-corner primary stroke (`0.44` roughness) + wispy `0.85px / 48%` companion contour; major cards use native Excalidraw overlapping double strokes (`disableMultiStroke: false`, `0.86` roughness) with **zero black drop shadows**.
- **Shadow Restraint**: Tactile hard-offset shadows (`2px 2px 0 #141111`) are restricted to hero frames and primary actions — never stacked on nested controls or dense dashboard tables.

## License

MIT
