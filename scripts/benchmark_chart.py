#!/usr/bin/env python3
"""Draw docs/img/benchmark-{light,dark}.svg from the numbers in docs/BENCHMARKS.md, copied here."""

from pathlib import Path

PANELS = [
    ("One 64 MiB file", 40, 10, [
        ("shift", 3.6), ("shift, no BBR", 11.5), ("scp", 34.5), ("rclone", 37.6), ("rsync", 39.4)]),
    ("1,000 files of 16 KiB", 180, 60, [
        ("shift", 1.2), ("shift, no BBR", 1.7), ("rsync", 5.2), ("rclone", 88.2), ("scp", 170.0)]),
]
THEMES = {
    "light": dict(bg="#ffffff", ink="#191919", dim="#666666", grid="#e6e6e6", us="#257de0", them="#a8a8a8"),
    "dark": dict(bg="#0d1117", ink="#efefef", dim="#9c9c9c", grid="#30363d", us="#338ced", them="#6e6e6e"),
}
WIDTH, HEIGHT, LABEL, PLOT, ROW, BAR, TOP = 880, 280, 100, 270, 32, 18, 84


def bar(x, y, w, h, color):
    r = min(4, w)
    return f'<path fill="{color}" d="M{x} {y}h{w - r:.1f}a{r} {r} 0 0 1 {r} {r}v{h - 2 * r}a{r} {r} 0 0 1 -{r} {r}h-{w - r:.1f}z"/>'


def draw(c):
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" role="img" font-size="13" '
        f'font-family="system-ui, -apple-system, Segoe UI, Helvetica, Arial, sans-serif">',
        "<title>Seconds to upload over an emulated WAN; shift is fastest in both cases</title>",
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="{c["bg"]}"/>',
        f'<text x="16" y="28" font-size="16" font-weight="600" fill="{c["ink"]}">Seconds to upload over a WAN (shorter is better)</text>',
    ]
    for i, (title, top, step, rows) in enumerate(PANELS):
        x0 = 16 + LABEL + i * (WIDTH // 2)
        bottom = TOP + ROW * len(rows)
        out.append(f'<text x="{x0}" y="{TOP - 18}" font-weight="600" fill="{c["ink"]}">{title}</text>')
        for tick in range(0, top + 1, step):
            x = x0 + PLOT * tick / top
            out.append(f'<path stroke="{c["grid"]}" d="M{x:.1f} {TOP - 6}V{bottom}"/>')
            out.append(f'<text x="{x:.1f}" y="{bottom + 18}" text-anchor="middle" font-size="11" fill="{c["dim"]}">{tick}</text>')
        for n, (name, value) in enumerate(rows):
            y, w = TOP + n * ROW, max(2, PLOT * value / top)
            us = name.startswith("shift")
            out.append(f'<text x="{x0 - 8}" y="{y + 14}" text-anchor="end" fill="{c["ink"] if us else c["dim"]}">{name}</text>')
            out.append(bar(x0, y, w, BAR, c["us"] if us else c["them"]))
            out.append(f'<text x="{x0 + w + 6:.1f}" y="{y + 14}" fill="{c["ink"]}" stroke="{c["bg"]}" stroke-width="4" paint-order="stroke">{value:.1f}</text>')
    return "\n".join(out + ["</svg>", ""])


for name, colors in THEMES.items():
    (Path(__file__).resolve().parent.parent / f"docs/img/benchmark-{name}.svg").write_text(draw(colors))
