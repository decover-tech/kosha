#!/usr/bin/env python3
"""Render a Twitter/LinkedIn/docs benchmark card (PNG) from Kosha vs Chroma results.json.

Follows the Kosha brand kit v1.0 (Public Sans + JetBrains Mono, square corners,
1px rules, signal blue for Kosha, editorial light theme by default with optional
dark theme via `--theme dark`).

Uses pure Python SVG generation + `rsvg-convert` for crisp 2x retina PNG output
(2400x1260, 1.91:1 social card aspect ratio).
"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import math
import subprocess
from pathlib import Path
from xml.sax.saxutils import escape


THEMES = {
    "light": {
        "bg": "#FFFFFF",
        "raised": "#F7F8FA",
        "ink": "#141417",
        "muted": "#62626E",
        "faint": "#8C8C98",
        "border": "#DDDFE3",
        "row_rule": "#E6E8EC",
        "grid": "#ECEEF2",
        "axis": "#D4D7DD",
        "strong_rule": "#1A1A1E",
        "mark_bg": "#1A1A1E",
        "mark_fg": "#FFFFFF",
        "kosha_bar": "#3366AA",
        "kosha_val": "#141417",
        "chroma_bar": "#C5C9D1",
        "chroma_val": "#62626E",
        "win_bg": "#EDF6F0",
        "win_border": "#B8DEC4",
        "win_fg": "#1E6034",
        "neutral_bg": "#F3F4F5",
        "neutral_border": "#DDDFE3",
        "neutral_fg": "#52525C",
    },
    "dark": {
        "bg": "#000000",
        "raised": "#0B0B0D",
        "ink": "#FFFFFF",
        "muted": "#A1A1AA",
        "faint": "#71717A",
        "border": "#27272A",
        "row_rule": "#1F1F23",
        "grid": "#18181B",
        "axis": "#27272A",
        "strong_rule": "#FFFFFF",
        "mark_bg": "#FFFFFF",
        "mark_fg": "#000000",
        "kosha_bar": "#A9CAFA",
        "kosha_val": "#FFFFFF",
        "chroma_bar": "#52525B",
        "chroma_val": "#A1A1AA",
        "win_bg": "#0B1F13",
        "win_border": "#245437",
        "win_fg": "#B4E5C2",
        "neutral_bg": "#0B0B0D",
        "neutral_border": "#27272A",
        "neutral_fg": "#D4D4D8",
    },
}

SANS = "Public Sans, Helvetica Neue, Arial, sans-serif"
MONO = "JetBrainsMono Nerd Font Mono, JetBrains Mono, Menlo, Monaco, monospace"


def _format_month_year(timestamp_utc: str | None) -> str:
    if not timestamp_utc:
        return ""
    try:
        dt = datetime.fromisoformat(timestamp_utc.replace("Z", "+00:00"))
        return dt.strftime("%b %Y").upper()
    except ValueError:
        return ""


def _nice_ticks(max_ms: float) -> tuple[float, list[int]]:
    if max_ms <= 4.0:
        step = 1
    elif max_ms <= 10.0:
        step = 2
    elif max_ms <= 25.0:
        step = 5
    else:
        step = 10
    top_tick = int(math.ceil(max_ms / step) * step)
    ticks = list(range(0, top_tick + 1, step))
    # Keep a small margin above max_ms so the longest bar sits nicely on scale.
    scale_max = max(float(top_tick), max_ms * 1.05)
    return scale_max, ticks


def build_svg(data: dict, theme: str = "light") -> str:
    t = THEMES[theme]
    cfg = data["config"]
    kw = data["kosha"]["workloads"]
    cw = data["chroma"]["workloads"]

    rows = [
        {
            "title": "Unfiltered kNN",
            "sub": f"100% corpus · k={cfg['k']} cosine",
            "kosha_ms": kw["knn_unfiltered"]["latency"]["p50_ms"],
            "chroma_ms": cw["knn_unfiltered"]["latency"]["p50_ms"],
        },
        {
            "title": "Equality-filtered kNN",
            "sub": "category = catX · 10% selectivity",
            "kosha_ms": kw["knn_filter_eq"]["latency"]["p50_ms"],
            "chroma_ms": cw["knn_filter_eq"]["latency"]["p50_ms"],
        },
        {
            "title": "Compound-filtered kNN",
            "sub": "category + year >= 2023 · 5% selectivity",
            "kosha_ms": kw["knn_filter_compound"]["latency"]["p50_ms"],
            "chroma_ms": cw["knn_filter_compound"]["latency"]["p50_ms"],
        },
    ]

    max_ms = max(max(r["kosha_ms"], r["chroma_ms"]) for r in rows)
    scale_max, ticks = _nice_ticks(max_ms)

    left_x = 56
    right_x = 1144
    bar_x = 408
    bar_track_w = 532.0

    header_rule_y = 208
    row_h = 102
    rows_bottom_y = header_rule_y + len(rows) * row_h  # 514

    # Vertical gridlines & bottom axis tick labels
    grid_lines: list[str] = []
    tick_labels: list[str] = []
    for i, tick in enumerate(ticks):
        tx = bar_x + (tick / scale_max) * bar_track_w
        stroke = t["axis"] if tick == 0 else t["grid"]
        dash = "" if tick == 0 else ' stroke-dasharray="2,3"'
        grid_lines.append(
            f'    <line x1="{tx:.1f}" y1="{header_rule_y + 1}" x2="{tx:.1f}" y2="{rows_bottom_y}" stroke="{stroke}" stroke-width="1"{dash}/>'
        )
        label = f"{tick} ms" if i == len(ticks) - 1 else f"{tick}"
        anchor = "start" if tick == 0 else "middle"
        tick_labels.append(
            f'    <text x="{tx:.1f}" y="{rows_bottom_y + 20}" text-anchor="{anchor}" fill="{t["faint"]}" font-size="11" font-family="{MONO}">{label}</text>'
        )

    # Row blocks
    row_blocks: list[str] = []
    badge_w = 132
    badge_x = right_x - badge_w  # 1012

    for idx, r in enumerate(rows):
        ry = header_rule_y + idx * row_h
        k_w = max(4.0, (r["kosha_ms"] / scale_max) * bar_track_w)
        c_w = max(4.0, (r["chroma_ms"] / scale_max) * bar_track_w)

        ratio = r["chroma_ms"] / r["kosha_ms"] if r["kosha_ms"] > 0 else 1.0
        if ratio >= 1.15:
            badge_text = f"{ratio:.1f}× faster"
            badge_bg = t["win_bg"]
            badge_border = t["win_border"]
            badge_fg = t["win_fg"]
            badge_weight = "700"
        else:
            diff = r["kosha_ms"] - r["chroma_ms"]
            badge_text = f"+{diff:.2f} ms" if diff >= 0 else f"{diff:.2f} ms"
            badge_bg = t["neutral_bg"]
            badge_border = t["neutral_border"]
            badge_fg = t["neutral_fg"]
            badge_weight = "500"

        k_val_x = bar_x + k_w + 11
        c_val_x = bar_x + c_w + 11
        divider_y = ry + row_h

        row_blocks.append(
            f"""  <!-- Row {idx + 1}: {escape(r['title'])} -->
  <g>
    <text x="{left_x}" y="{ry + 45}" fill="{t['ink']}" font-size="18" font-weight="700" font-family="{SANS}">{escape(r['title'])}</text>
    <text x="{left_x}" y="{ry + 68}" fill="{t['muted']}" font-size="12" font-family="{MONO}">{escape(r['sub'])}</text>

    <!-- Kosha bar -->
    <rect x="{bar_x}" y="{ry + 25}" width="{k_w:.1f}" height="22" fill="{t['kosha_bar']}"/>
    <text x="{k_val_x:.1f}" y="{ry + 41}" fill="{t['kosha_val']}" font-size="14.5" font-weight="700" font-family="{MONO}">{r['kosha_ms']:.2f} ms</text>

    <!-- Chroma bar -->
    <rect x="{bar_x}" y="{ry + 54}" width="{c_w:.1f}" height="22" fill="{t['chroma_bar']}"/>
    <text x="{c_val_x:.1f}" y="{ry + 70}" fill="{t['chroma_val']}" font-size="13.5" font-weight="400" font-family="{MONO}">{r['chroma_ms']:.2f} ms</text>

    <!-- Delta callout -->
    <rect x="{badge_x}" y="{ry + 33}" width="{badge_w}" height="36" fill="{badge_bg}" stroke="{badge_border}" stroke-width="1"/>
    <text x="{badge_x + badge_w / 2:.1f}" y="{ry + 55.5}" text-anchor="middle" fill="{badge_fg}" font-size="13.5" font-weight="{badge_weight}" font-family="{MONO}">{escape(badge_text)}</text>

    <line x1="{left_x}" y1="{divider_y}" x2="{right_x}" y2="{divider_y}" stroke="{t['row_rule']}" stroke-width="1"/>
  </g>"""
        )

    chroma_ver = escape(str(data["versions"]["chromadb"]))
    cpu = escape(str(data["machine"].get("cpu_brand", "Local CPU")))
    docs_k = f"{cfg['docs'] // 1000}k" if cfg["docs"] % 1000 == 0 else f"{cfg['docs']:,}"
    dim = cfg["dim"]
    k = cfg["k"]
    n_timed = cfg["queries"] * cfg["reps"]
    month_year = _format_month_year(data.get("timestamp_utc"))
    eyebrow = (
        f"KOSHA · LOCAL VECTOR BENCHMARK · {month_year}"
        if month_year
        else "KOSHA · LOCAL VECTOR BENCHMARK"
    )

    return f"""<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 1200 630">
  <!-- Background & 1px editorial frame -->
  <rect width="1200" height="630" fill="{t['bg']}"/>
  <rect x="0.5" y="0.5" width="1199" height="629" fill="none" stroke="{t['border']}" stroke-width="1"/>

  <!-- Top eyebrow with Kosha aperture mark -->
  <g>
    <rect x="{left_x}" y="38" width="20" height="20" fill="{t['mark_bg']}"/>
    <rect x="{left_x + 4}" y="42" width="12" height="12" fill="none" stroke="{t['mark_fg']}" stroke-width="2.5"/>
    <rect x="{left_x + 10}" y="48" width="6" height="6" fill="{t['mark_fg']}"/>
    <text x="{left_x + 30}" y="52.5" fill="{t['muted']}" font-size="12" font-weight="500" letter-spacing="1.4" font-family="{MONO}">{escape(eyebrow)}</text>
  </g>

  <!-- Title & subtitle -->
  <text x="{left_x}" y="112" fill="{t['ink']}" font-size="42" font-weight="700" letter-spacing="-0.8" font-family="{SANS}">Kosha vs. Chroma</text>
  <text x="{left_x}" y="143" fill="{t['muted']}" font-size="16.5" font-weight="400" font-family="{SANS}">p50 query latency (ms, lower is better) · 100% recall@{k} on both engines</text>

  <!-- Legend (top-right, square-cornered, 1px bordered) -->
  <g transform="translate(830, 99)">
    <rect x="0" y="0" width="314" height="44" fill="{t['raised']}" stroke="{t['border']}" stroke-width="1"/>
    <rect x="18" y="16" width="12" height="12" fill="{t['kosha_bar']}"/>
    <text x="38" y="27" fill="{t['ink']}" font-size="13.5" font-weight="700" font-family="{SANS}">Kosha <tspan fill="{t['muted']}" font-size="12" font-weight="400" font-family="{MONO}">v0.2.0</tspan></text>
    <rect x="160" y="16" width="12" height="12" fill="{t['chroma_bar']}"/>
    <text x="180" y="27" fill="{t['ink']}" font-size="13.5" font-weight="600" font-family="{SANS}">Chroma <tspan fill="{t['muted']}" font-size="12" font-weight="400" font-family="{MONO}">v{chroma_ver}</tspan></text>
  </g>

  <!-- Column headers & strong rule -->
  <text x="{left_x}" y="195" fill="{t['muted']}" font-size="11" font-weight="500" letter-spacing="1.2" font-family="{MONO}">WORKLOAD</text>
  <text x="{bar_x}" y="195" fill="{t['muted']}" font-size="11" font-weight="500" letter-spacing="1.2" font-family="{MONO}">P50 LATENCY (MS)</text>
  <text x="{right_x}" y="195" text-anchor="end" fill="{t['muted']}" font-size="11" font-weight="500" letter-spacing="1.2" font-family="{MONO}">SPEEDUP</text>
  <line x1="{left_x}" y1="{header_rule_y}" x2="{right_x}" y2="{header_rule_y}" stroke="{t['strong_rule']}" stroke-width="1.5"/>

  <!-- Scale gridlines -->
  <g>
{chr(10).join(grid_lines)}
  </g>

  <!-- Benchmark rows -->
{chr(10).join(row_blocks)}

  <!-- Axis ticks -->
  <g>
{chr(10).join(tick_labels)}
  </g>

  <!-- Footer -->
  <line x1="{left_x}" y1="556" x2="{right_x}" y2="556" stroke="{t['border']}" stroke-width="1"/>
  <text x="{left_x}" y="588" fill="{t['muted']}" font-size="12" font-family="{MONO}">{docs_k} × {dim}-d f32 · {n_timed} queries/workload · loopback HTTP · no result cache</text>
  <text x="{right_x}" y="588" text-anchor="end" fill="{t['muted']}" font-size="12" font-family="{MONO}">{cpu} · local microbench</text>
</svg>
"""


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--results",
        type=Path,
        default=Path("scripts/bench/compare/out/chroma/results.json"),
    )
    ap.add_argument(
        "--out",
        type=Path,
        default=Path("scripts/bench/compare/chroma/kosha-vs-chroma-card.png"),
    )
    ap.add_argument("--theme", choices=("light", "dark"), default="dark")
    ap.add_argument("--width", type=int, default=2400)
    ap.add_argument("--height", type=int, default=1260)
    args = ap.parse_args()

    data = json.loads(args.results.read_text())
    svg = build_svg(data, theme=args.theme)

    svg_path = args.out.with_suffix(".svg")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    svg_path.write_text(svg)

    subprocess.run(
        [
            "rsvg-convert",
            "-w",
            str(args.width),
            "-h",
            str(args.height),
            str(svg_path),
            "-o",
            str(args.out),
        ],
        check=True,
    )
    svg_path.unlink(missing_ok=True)
    print(f"Wrote {args.out} ({args.width}x{args.height}, theme={args.theme})")


if __name__ == "__main__":
    main()
