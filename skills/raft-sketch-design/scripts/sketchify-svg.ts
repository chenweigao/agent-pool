#!/usr/bin/env node --experimental-strip-types
/**
 * Deterministic Rough.js SVG post-processor (Raft Sketch Design System · Outer-B + Card-A).
 *
 * Converts clean geometric SVG masters into restrained hand-drawn technical diagrams:
 * - Outer Plate: Scheme B (Editorial Fountain-Pen — locked-corner primary + 0.85px/48% ghost)
 * - Major Cards: Scheme A (Excalidraw native overlapping double-stroke on same contour)
 * - Small Badges / Connectors / Open-V Arrows: restrained single stroke, zero drop shadows
 *
 * Usage:
 *   node --experimental-strip-types sketchify-svg.ts <input-clean.svg> <output.svg> [--seed=101] [--preset=architect-restrained|artist]
 */

import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

export interface SketchStrokeToken {
  roughness: number;
  bowing: number;
  preserveVertices: boolean;
  disableMultiStroke: boolean;
}

export interface SketchArrowToken extends SketchStrokeToken {
  length: number;
  angleRad: number;
}

export interface SketchPreset {
  name: string;
  box: SketchStrokeToken;
  smallBox: SketchStrokeToken;
  connector: SketchStrokeToken;
  divider: SketchStrokeToken;
  arrowhead: SketchArrowToken;
  circle: {
    roughness: number;
    bowing: number;
    disableMultiStroke: boolean;
  };
}

/**
 * Industry-aligned hand-drawn token presets built on Rough.js (Excalidraw + D2 Sketch):
 * - `architect-restrained` (default): single 0.5mm technical drafting pen stroke,
 *   locked vertices, crisp flat pastel fills underneath dense CJK/mono typography.
 * - `artist`: warmer double-stroke Excalidraw whiteboard feel for light conceptual sketches.
 */
export const SKETCH_PRESETS: Record<string, SketchPreset> = {
  'architect-restrained': {
    name: 'architect-restrained',
    box: {
      roughness: 0.48,
      bowing: 0.72,
      preserveVertices: true,
      disableMultiStroke: true,
    },
    smallBox: {
      roughness: 0.28,
      bowing: 0.42,
      preserveVertices: true,
      disableMultiStroke: true,
    },
    connector: {
      roughness: 0.62,
      bowing: 1.05,
      preserveVertices: true,
      disableMultiStroke: true,
    },
    divider: {
      roughness: 0.28,
      bowing: 0.35,
      preserveVertices: true,
      disableMultiStroke: true,
    },
    arrowhead: {
      roughness: 0.42,
      bowing: 0.35,
      preserveVertices: true,
      disableMultiStroke: true,
      length: 9.5,
      angleRad: (26 * Math.PI) / 180,
    },
    circle: {
      roughness: 0.42,
      bowing: 0.5,
      disableMultiStroke: true,
    },
  },
  artist: {
    name: 'artist',
    box: {
      roughness: 0.95,
      bowing: 1.15,
      preserveVertices: true,
      disableMultiStroke: false,
    },
    smallBox: {
      roughness: 0.55,
      bowing: 0.7,
      preserveVertices: true,
      disableMultiStroke: true,
    },
    connector: {
      roughness: 1.35,
      bowing: 1.9,
      preserveVertices: true,
      disableMultiStroke: false,
    },
    divider: {
      roughness: 0.65,
      bowing: 0.75,
      preserveVertices: true,
      disableMultiStroke: true,
    },
    arrowhead: {
      roughness: 0.85,
      bowing: 0.75,
      preserveVertices: true,
      disableMultiStroke: false,
      length: 11,
      angleRad: (27 * Math.PI) / 180,
    },
    circle: {
      roughness: 1.0,
      bowing: 0.9,
      disableMultiStroke: false,
    },
  },
};

interface RoughPathInfo {
  d: string;
  stroke?: string;
  strokeWidth?: number;
  fill?: string;
}

interface RoughGenerator {
  path(d: string, options?: Record<string, unknown>): unknown;
  line(x1: number, y1: number, x2: number, y2: number, options?: Record<string, unknown>): unknown;
  linearPath(points: [number, number][], options?: Record<string, unknown>): unknown;
  circle(x: number, y: number, diameter: number, options?: Record<string, unknown>): unknown;
  toPaths(drawable: unknown): RoughPathInfo[];
}

let cachedGenerator: RoughGenerator | null = null;

async function loadRoughGenerator(): Promise<RoughGenerator> {
  if (cachedGenerator) return cachedGenerator;

  const resolvers = [
    createRequire(resolve(process.cwd(), 'package.json')),
    createRequire(import.meta.url),
  ];

  let roughEntry: string | null = process.env.RAFT_ROUGHJS_PATH || null;
  for (const req of resolvers) {
    if (roughEntry) break;
    try {
      roughEntry = req.resolve('roughjs/bundled/rough.esm.js');
      break;
    } catch {
      try {
        const mermaidPkg = req.resolve('mermaid/package.json');
        roughEntry = createRequire(mermaidPkg).resolve('roughjs/bundled/rough.esm.js');
        break;
      } catch {
        // try next resolver
      }
    }
  }

  if (!roughEntry) {
    throw new Error(
      'Cannot locate roughjs/bundled/rough.esm.js. Install roughjs (`npm i -D roughjs`) in your project or set RAFT_ROUGHJS_PATH.',
    );
  }

  const mod = (await import(pathToFileURL(roughEntry).href)) as {
    default?: { generator: () => RoughGenerator };
    generator?: () => RoughGenerator;
  };
  const factory = mod.default?.generator ?? mod.generator;
  if (!factory) {
    throw new Error('Failed to load Rough.js generator()');
  }
  cachedGenerator = factory();
  return cachedGenerator;
}

function parseAttrs(tagStr: string): Record<string, string> {
  const attrs: Record<string, string> = {};
  const re = /([a-zA-Z0-9_:-]+)\s*=\s*"([^"]*)"/g;
  let match: RegExpExecArray | null;
  while ((match = re.exec(tagStr)) !== null) {
    attrs[match[1]] = match[2];
  }
  return attrs;
}

function roundedRectPath(x: number, y: number, w: number, h: number, rx = 0): string {
  const r = Math.min(rx, w / 2, h / 2);
  if (r <= 0.5) {
    return `M ${x} ${y} L ${x + w} ${y} L ${x + w} ${y + h} L ${x} ${y + h} Z`;
  }
  return [
    `M ${x + r} ${y}`,
    `L ${x + w - r} ${y}`,
    `Q ${x + w} ${y} ${x + w} ${y + r}`,
    `L ${x + w} ${y + h - r}`,
    `Q ${x + w} ${y + h} ${x + w - r} ${y + h}`,
    `L ${x + r} ${y + h}`,
    `Q ${x} ${y + h} ${x} ${y + h - r}`,
    `L ${x} ${y + r}`,
    `Q ${x} ${y} ${x + r} ${y}`,
    'Z',
  ].join(' ');
}

function drawableToSvgPaths(gen: RoughGenerator, drawable: unknown, extraAttrs = ''): string {
  const paths = gen.toPaths(drawable);
  return paths
    .map(
      (p) =>
        `<path d="${p.d}" fill="${p.fill || 'none'}" stroke="${p.stroke || 'none'}" stroke-width="${p.strokeWidth || 1.5}" stroke-linecap="round" stroke-linejoin="round"${extraAttrs}/>`,
    )
    .join('\n  ');
}

function handDrawnArrowHead(
  gen: RoughGenerator,
  preset: SketchPreset,
  x2: number,
  y2: number,
  dx: number,
  dy: number,
  color: string,
  strokeWidth: number,
  seed: number,
): string {
  const len = Math.hypot(dx, dy);
  if (len < 1e-4) return '';
  const ux = dx / len;
  const uy = dy / len;
  const { length: L, angleRad: a, ...opts } = preset.arrowhead;
  const cos = Math.cos(a);
  const sin = Math.sin(a);
  const w1x = x2 - L * (ux * cos - uy * sin);
  const w1y = y2 - L * (ux * sin + uy * cos);
  const w2x = x2 - L * (ux * cos + uy * sin);
  const w2y = y2 - L * (-ux * sin + uy * cos);

  const sw = Math.max(1.5, strokeWidth * 0.92);
  const d1 = gen.line(w1x, w1y, x2, y2, { ...opts, stroke: color, strokeWidth: sw, seed });
  const d2 = gen.line(w2x, w2y, x2, y2, { ...opts, stroke: color, strokeWidth: sw, seed: seed + 11 });
  return `${drawableToSvgPaths(gen, d1)}\n  ${drawableToSvgPaths(gen, d2)}`;
}

function extractEndTangent(d: string): { x2: number; y2: number; dx: number; dy: number } {
  const tokens = d.match(/[MLQCmlqc]|-?\d*\.?\d+/g) ?? [];
  let cx = 0;
  let cy = 0;
  let px = 0;
  let py = 0;
  let cmd = '';
  let i = 0;
  while (i < tokens.length) {
    if (/^[MLQCmlqc]$/.test(tokens[i])) {
      cmd = tokens[i++];
      continue;
    }
    if (cmd === 'M' || cmd === 'L') {
      px = cx;
      py = cy;
      cx = parseFloat(tokens[i++]);
      cy = parseFloat(tokens[i++]);
    } else if (cmd === 'Q') {
      px = parseFloat(tokens[i++]);
      py = parseFloat(tokens[i++]);
      cx = parseFloat(tokens[i++]);
      cy = parseFloat(tokens[i++]);
    } else if (cmd === 'C') {
      i += 2;
      px = parseFloat(tokens[i++]);
      py = parseFloat(tokens[i++]);
      cx = parseFloat(tokens[i++]);
      cy = parseFloat(tokens[i++]);
    } else {
      i++;
    }
  }
  return { x2: cx, y2: cy, dx: cx - px, dy: cy - py };
}

export async function sketchifySvg(
  svgText: string,
  options: { seed?: number; preset?: string } = {},
): Promise<string> {
  const gen = await loadRoughGenerator();
  const presetName = options.preset ?? 'architect-restrained';
  const preset = SKETCH_PRESETS[presetName];
  if (!preset) {
    throw new Error(`Unknown sketch preset "${presetName}". Available: ${Object.keys(SKETCH_PRESETS).join(', ')}`);
  }

  let seedCounter = options.seed ?? 101;
  const nextSeed = () => (seedCounter += 17);

  const defsMatch = svgText.match(/<defs>[\s\S]*?<\/defs>/);
  const defsBlock = defsMatch ? defsMatch[0] : '';
  const body = defsMatch ? svgText.replace(defsBlock, '__DEFS_PLACEHOLDER__') : svgText;

  let out = body;

  // 0. Strip any hard offset drop-shadow <rect> elements (e.g. +2..+6px dark shadow
  // behind a matching card <rect>); Raft Sketch diagrams use clean double-layer hand-drawn
  // borders instead of solid black drop-shadow rectangles.
  {
    const lines = out.split('\n');
    const cleaned: string[] = [];
    for (let i = 0; i < lines.length; i++) {
      const cur = lines[i];
      const next = lines[i + 1] ?? '';
      const m1 = cur.match(/^\s*<rect\b([^>]*)\/>\s*$/);
      const m2 = next.match(/^\s*<rect\b([^>]*)\/>\s*$/);
      if (m1 && m2) {
        const a1 = parseAttrs(m1[1]);
        const a2 = parseAttrs(m2[1]);
        const x1 = parseFloat(a1.x || 'NaN');
        const y1 = parseFloat(a1.y || 'NaN');
        const w1 = parseFloat(a1.width || 'NaN');
        const h1 = parseFloat(a1.height || 'NaN');
        const x2 = parseFloat(a2.x || 'NaN');
        const y2 = parseFloat(a2.y || 'NaN');
        const w2 = parseFloat(a2.width || 'NaN');
        const h2 = parseFloat(a2.height || 'NaN');
        const isShadow =
          a1.fill === '#141111' &&
          (!a1.stroke || a1.stroke === 'none') &&
          Math.abs(w1 - w2) <= 1.5 &&
          Math.abs(h1 - h2) <= 1.5 &&
          x1 - x2 >= 1 &&
          x1 - x2 <= 6 &&
          y1 - y2 >= 1 &&
          y1 - y2 <= 6;
        if (isShadow) {
          continue;
        }
      }
      cleaned.push(cur);
    }
    out = cleaned.join('\n');
  }

  // 1. Stroked <rect> elements -> preserve crisp flat fills underneath + organic pen border
  //    (outer canvas plate & major dark-ink panels receive double-layer hand-drawn borders)
  out = out.replace(/<rect\b([^>]*)\/>/g, (full, attrStr: string) => {
    const a = parseAttrs(attrStr);
    const w = parseFloat(a.width || '0');
    const h = parseFloat(a.height || '0');
    const x = parseFloat(a.x || '0');
    const y = parseFloat(a.y || '0');
    const rx = parseFloat(a.rx || '0');
    const fill = a.fill || 'none';
    const stroke = a.stroke || 'none';
    const sw = parseFloat(a['stroke-width'] || '1.4');

    if (fill.startsWith('url(#dotGrid)') || stroke === 'none' || w > 1180) {
      return full;
    }
    if (w <= 22 && h <= 22) {
      return full;
    }

    const isSmall = w < 160 || h < 34;
    const isOuterPlate = w >= 900 && h >= 400 && x <= 20 && y <= 20 && stroke === '#141111';
    const isMajorCard =
      !isOuterPlate &&
      !a['stroke-dasharray'] &&
      w >= 140 &&
      h >= 54 &&
      stroke === '#141111' &&
      sw >= 1.35;
    const token = isSmall ? preset.smallBox : preset.box;
    const seed = nextSeed();
    const rectD = roundedRectPath(x, y, w, h, rx);
    const dashAttr = a['stroke-dasharray'] ? ` stroke-dasharray="${a['stroke-dasharray']}"` : '';

    const roughStroke = gen.path(rectD, {
      ...token,
      stroke,
      strokeWidth: sw,
      seed,
    });

    const fillOnly =
      fill !== 'none'
        ? `<rect x="${x}" y="${y}" width="${w}" height="${h}"${rx ? ` rx="${rx}"` : ''} fill="${fill}"${a.opacity ? ` opacity="${a.opacity}"` : ''}/>`
        : '';

    if (isOuterPlate) {
      // Scheme B (Editorial Fountain-Pen): crisp locked primary + wispy ghost companion on same contour
      const primaryOuter = gen.path(rectD, {
        roughness: 0.44,
        bowing: 0.65,
        preserveVertices: true,
        disableMultiStroke: true,
        stroke: '#141111',
        strokeWidth: Math.max(1.6, sw),
        seed,
      });
      const ghostOuter = gen.path(rectD, {
        roughness: 1.18,
        bowing: 1.45,
        maxRandomnessOffset: 2.0,
        preserveVertices: false,
        disableMultiStroke: true,
        stroke: '#141111',
        strokeWidth: 0.85,
        seed: nextSeed(),
      });
      const outerParts: string[] = [];
      if (fillOnly) outerParts.push(fillOnly);
      outerParts.push(drawableToSvgPaths(gen, primaryOuter, ' data-double-border="outer-b-primary"'));
      outerParts.push(
        drawableToSvgPaths(gen, ghostOuter, ' stroke-opacity="0.48" data-double-border="outer-b-ghost"'),
      );
      return outerParts.join('\n  ');
    }

    if (isMajorCard) {
      // Scheme A (Excalidraw Native Overlapping Multi-Stroke): two organic weaving passes on same contour
      const multiCard = gen.path(rectD, {
        roughness: 0.86,
        bowing: 0.94,
        maxRandomnessOffset: 1.6,
        preserveVertices: false,
        disableMultiStroke: false,
        stroke,
        strokeWidth: Math.min(1.45, sw),
        seed,
      });
      const cardParts: string[] = [];
      if (fillOnly) cardParts.push(fillOnly);
      cardParts.push(drawableToSvgPaths(gen, multiCard, ' data-double-border="card-a"'));
      return cardParts.join('\n  ');
    }

    const parts: string[] = [];
    if (fillOnly) parts.push(fillOnly);
    parts.push(drawableToSvgPaths(gen, roughStroke, dashAttr));
    return parts.join('\n  ');
  });

  // 2. <line> elements -> forward stroke-dasharray & opacity; replace marker-end with open-V chevron
  out = out.replace(/<line\b([^>]*)\/>/g, (full, attrStr: string) => {
    const a = parseAttrs(attrStr);
    const x1 = parseFloat(a.x1 || '0');
    const y1 = parseFloat(a.y1 || '0');
    const x2 = parseFloat(a.x2 || '0');
    const y2 = parseFloat(a.y2 || '0');
    const stroke = a.stroke || '#141111';
    const sw = parseFloat(a['stroke-width'] || '1.6');
    const hasArrow = Boolean(a['marker-end']);
    const opacityAttr = a.opacity ? ` opacity="${a.opacity}"` : '';
    const dashAttr = a['stroke-dasharray'] ? ` stroke-dasharray="${a['stroke-dasharray']}"` : '';

    if (a.opacity && parseFloat(a.opacity) <= 0.25) {
      return full;
    }

    const seed = nextSeed();
    let ex = x2;
    let ey = y2;
    const len = Math.hypot(x2 - x1, y2 - y1);
    if (hasArrow && len > 8) {
      ex = x2 - ((x2 - x1) / len) * 1.5;
      ey = y2 - ((y2 - y1) / len) * 1.5;
    }

    const token = hasArrow ? preset.connector : preset.divider;
    const roughLine = gen.line(x1, y1, ex, ey, {
      ...token,
      stroke,
      strokeWidth: sw,
      seed,
    });

    let result = drawableToSvgPaths(gen, roughLine, `${dashAttr}${opacityAttr}`);
    if (hasArrow) {
      result += '\n  ' + handDrawnArrowHead(gen, preset, x2, y2, x2 - x1, y2 - y1, stroke, sw, nextSeed());
    }
    return result;
  });

  // 3. Connector <path> elements -> rounded elbows & curves with hand-drawn chevron heads
  //    Skip paths already emitted by rect/line sketch steps (which carry stroke-linecap="round").
  out = out.replace(/<path\b([^>]*)\/>/g, (full, attrStr: string) => {
    const a = parseAttrs(attrStr);
    if (!a.d || (a.fill && a.fill !== 'none')) return full;
    if (a['data-double-border'] || a['stroke-linecap'] === 'round') return full;
    const stroke = a.stroke || '#141111';
    const sw = parseFloat(a['stroke-width'] || '2');
    const hasArrow = Boolean(a['marker-end']);
    const dashAttr = a['stroke-dasharray'] ? ` stroke-dasharray="${a['stroke-dasharray']}"` : '';

    const seed = nextSeed();
    const roughPath = gen.path(a.d, {
      ...preset.connector,
      stroke,
      strokeWidth: sw,
      seed,
    });

    let result = drawableToSvgPaths(gen, roughPath, dashAttr);
    if (hasArrow) {
      const { x2, y2, dx, dy } = extractEndTangent(a.d);
      result += '\n  ' + handDrawnArrowHead(gen, preset, x2, y2, dx, dy, stroke, sw, nextSeed());
    }
    return result;
  });

  // 4. <polyline> chart ridges (e.g., Roofline)
  out = out.replace(/<polyline\b([^>]*)\/>/g, (full, attrStr: string) => {
    const a = parseAttrs(attrStr);
    if (!a.points) return full;
    const pts = a.points
      .trim()
      .split(/\s+/)
      .map((pair) => pair.split(',').map(Number) as [number, number]);
    const stroke = a.stroke || '#141111';
    const sw = parseFloat(a['stroke-width'] || '2.2');
    const roughPoly = gen.linearPath(pts, {
      roughness: 0.45,
      bowing: 0.55,
      preserveVertices: true,
      disableMultiStroke: true,
      stroke,
      strokeWidth: sw,
      seed: nextSeed(),
    });
    return drawableToSvgPaths(gen, roughPoly);
  });

  // 5. Port <circle> dots
  out = out.replace(/<circle\b([^>]*)\/>/g, (full, attrStr: string) => {
    const a = parseAttrs(attrStr);
    const r = parseFloat(a.r || '0');
    if (r < 2) return full;
    const cx = parseFloat(a.cx || '0');
    const cy = parseFloat(a.cy || '0');
    const fill = a.fill || '#f8d848';
    const stroke = a.stroke || '#141111';
    const sw = parseFloat(a['stroke-width'] || '1.4');
    const roughCircle = gen.circle(cx, cy, r * 2.05, {
      ...preset.circle,
      fill,
      fillStyle: 'solid',
      stroke,
      strokeWidth: sw,
      seed: nextSeed(),
    });
    return drawableToSvgPaths(gen, roughCircle);
  });

  return out.replace('__DEFS_PLACEHOLDER__', defsBlock);
}

/**
 * Idempotently upgrades an already-sketched blogv2 SVG to the approved
 * Outer-B (fountain-pen primary + wispy ghost) + Card-A (Excalidraw overlapping
 * multi-stroke on same contour) standard, removing any legacy shadow rects or
 * previous parallel double-border paths.
 */
export async function upgradeSketchedSvgToDoubleBorder(
  svgText: string,
  options: { seed?: number } = {},
): Promise<string> {
  if (svgText.includes('data-double-border="outer-b-ghost"') || svgText.includes('data-double-border="card-a"')) {
    return svgText;
  }

  const gen = await loadRoughGenerator();
  let seedCounter = options.seed ?? 801;
  const nextSeed = () => (seedCounter += 29);

  // Strip any previous parallel double-border companion paths first
  const rawLines = svgText
    .split('\n')
    .filter((line) => !line.includes('data-double-border="outer"') && !line.includes('data-double-border="card"'));

  const out: string[] = [];

  for (let i = 0; i < rawLines.length; i++) {
    const line = rawLines[i];
    const next = rawLines[i + 1] ?? '';

    // Drop any remaining offset #141111 drop-shadow rect
    const m1 = line.match(/^(\s*)<rect\b([^>]*)\/>\s*$/);
    const m2 = next.match(/^(\s*)<rect\b([^>]*)\/>\s*$/);
    if (m1 && m2) {
      const a1 = parseAttrs(m1[2]);
      const a2 = parseAttrs(m2[2]);
      const x1 = parseFloat(a1.x || 'NaN');
      const y1 = parseFloat(a1.y || 'NaN');
      const w1 = parseFloat(a1.width || 'NaN');
      const h1 = parseFloat(a1.height || 'NaN');
      const x2 = parseFloat(a2.x || 'NaN');
      const y2 = parseFloat(a2.y || 'NaN');
      const w2 = parseFloat(a2.width || 'NaN');
      const h2 = parseFloat(a2.height || 'NaN');
      if (
        a1.fill === '#141111' &&
        (!a1.stroke || a1.stroke === 'none') &&
        Math.abs(w1 - w2) <= 1.5 &&
        Math.abs(h1 - h2) <= 1.5 &&
        x1 - x2 >= 1 &&
        x1 - x2 <= 6 &&
        y1 - y2 >= 1 &&
        y1 - y2 <= 6
      ) {
        continue;
      }
    }

    out.push(line);

    const mFill = line.match(/^(\s*)<rect\b([^>]*)\/>\s*$/);
    const mPath = next.match(/^(\s*)<path\b([^>]*)\/>\s*$/);
    if (mFill && mPath) {
      const af = parseAttrs(mFill[2]);
      const ap = parseAttrs(mPath[2]);
      const x = parseFloat(af.x || '0');
      const y = parseFloat(af.y || '0');
      const w = parseFloat(af.width || '0');
      const h = parseFloat(af.height || '0');
      const rx = parseFloat(af.rx || '0');
      const stroke = ap.stroke || '';
      const sw = parseFloat(ap['stroke-width'] || '1.5');
      const isDashed = Boolean(ap['stroke-dasharray']);
      const indent = mPath[1];

      // Outer canvas plate -> Scheme B (crisp primary + wispy ghost on same contour)
      if (w >= 900 && h >= 400 && x <= 20 && y <= 20 && stroke === '#141111') {
        const rectD = roundedRectPath(x, y, w, h, rx);
        const primaryOuter = gen.path(rectD, {
          roughness: 0.44,
          bowing: 0.65,
          preserveVertices: true,
          disableMultiStroke: true,
          stroke: '#141111',
          strokeWidth: Math.max(1.6, sw),
          seed: nextSeed(),
        });
        const ghostOuter = gen.path(rectD, {
          roughness: 1.18,
          bowing: 1.45,
          maxRandomnessOffset: 2.0,
          preserveVertices: false,
          disableMultiStroke: true,
          stroke: '#141111',
          strokeWidth: 0.85,
          seed: nextSeed(),
        });
        out.push(
          `${indent}${drawableToSvgPaths(gen, primaryOuter, ' data-double-border="outer-b-primary"')}`,
        );
        out.push(
          `${indent}${drawableToSvgPaths(gen, ghostOuter, ' stroke-opacity="0.48" data-double-border="outer-b-ghost"')}`,
        );
        i++;
        continue;
      }

      // Major structural cards -> Scheme A (Excalidraw native overlapping multi-stroke on same contour)
      if (!isDashed && w >= 140 && h >= 54 && stroke === '#141111' && sw >= 1.35) {
        const rectD = roundedRectPath(x, y, w, h, rx);
        const multiCard = gen.path(rectD, {
          roughness: 0.86,
          bowing: 0.94,
          maxRandomnessOffset: 1.6,
          preserveVertices: false,
          disableMultiStroke: false,
          stroke,
          strokeWidth: Math.min(1.45, sw),
          seed: nextSeed(),
        });
        out.push(
          `${indent}${drawableToSvgPaths(gen, multiCard, ' data-double-border="card-a"')}`,
        );
        i++;
        continue;
      }
    }
  }

  return out.join('\n');
}

async function runCli(): Promise<void> {
  const args = process.argv.slice(2);
  const positional = args.filter((arg) => !arg.startsWith('--'));
  const seedFlag = args.find((arg) => arg.startsWith('--seed='));
  const presetFlag = args.find((arg) => arg.startsWith('--preset='));
  const upgradeFlag = args.includes('--upgrade-double-border');

  const inputPath = positional[0];
  const outputPath = positional[1];
  if (!inputPath || !outputPath) {
    console.error(
      'Usage: node --experimental-strip-types sketchify-svg.ts <clean-master.svg> <output.svg> [--seed=101] [--preset=architect-restrained|artist] [--upgrade-double-border]',
    );
    process.exit(1);
  }

  const seed = seedFlag ? Number(seedFlag.slice('--seed='.length)) : 101;
  const preset = presetFlag ? presetFlag.slice('--preset='.length) : 'architect-restrained';

  const source = readFileSync(resolve(inputPath), 'utf8');
  const rendered = upgradeFlag
    ? await upgradeSketchedSvgToDoubleBorder(source, { seed })
    : await sketchifySvg(source, { seed, preset });
  const absOut = resolve(outputPath);
  mkdirSync(dirname(absOut), { recursive: true });
  writeFileSync(absOut, rendered, 'utf8');
  console.log(
    `[diagram:sketch] mode=${upgradeFlag ? 'upgrade-double-border' : preset} seed=${seed} -> ${outputPath}`,
  );
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  await runCli();
}
