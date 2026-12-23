#!/usr/bin/env python3
"""Draw docs/img/benchmark-{light,dark}.svg from the numbers in docs/BENCHMARKS.md, copied here."""

from pathlib import Path

# Title, shift, rsync with BBR like shift, rsync with the default (CUBIC)
PANELS = [
    ("One new 64 MiB file", 3.6, 4.82, 45.05),
    ("1,000 new files of 16 KiB", 1.26, 2.06, 3.45),
    ("An edited 512 MiB file", 0.82, 1.65, 1.51),
    ("2,000 unchanged files", 0.30, 0.94, 0.97),
]
THEMES = {
    "light": dict(bg="#ffffff", ink="#191919", dim="#666666", grid="#e6e6e6", us="#257de0", them="#a8a8a8"),
    "dark": dict(bg="#0d1117", ink="#efefef", dim="#9c9c9c", grid="#30363d", us="#338ced", them="#6e6e6e"),
}
WIDTH, HEIGHT, LABEL, PLOT, ROW, BAR, TOP, PANEL = 880, 310, 80, 280, 26, 18, 80, 124


def bar(x, y, w, h, color):
    r = min(4, w)
    return f'<path fill="{color}" d="M{x} {y}h{w - r:.1f}a{r} {r} 0 0 1 {r} {r}v{h - 2 * r}a{r} {r} 0 0 1 -{r} {r}h-{w - r:.1f}z"/>'


def draw(c):
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" role="img" font-size="13" '
        f'font-family="system-ui, -apple-system, Segoe UI, Helvetica, Arial, sans-serif">',
        "<title>Seconds to upload over an emulated WAN; shift is faster than rsync in all four cases</title>",
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="{c["bg"]}"/>',
        f'<text x="16" y="28" font-size="16" font-weight="600" fill="{c["ink"]}">Seconds to upload over a WAN (shorter is better, each with its own scale)</text>',
    ]
    for i, (title, shift, rsync_bbr, rsync) in enumerate(PANELS):
        x0 = 16 + LABEL + i % 2 * (WIDTH // 2)
        top = TOP + i // 2 * PANEL
        out.append(f'<text x="{x0}" y="{top - 12}" font-weight="600" fill="{c["ink"]}">{title}</text>')
        for n, (name, value, color) in enumerate([("shift", shift, "us"), ("rsync, BBR", rsync_bbr, "them"), ("rsync", rsync, "them")]):
            y, w = top + n * ROW, PLOT * value / max(shift, rsync_bbr, rsync)
            out.append(f'<text x="{x0 - 8}" y="{y + 14}" text-anchor="end" fill="{c["ink"]}">{name}</text>')
            out.append(bar(x0, y, w, BAR, c[color]))
            out.append(f'<text x="{x0 + w + 6:.1f}" y="{y + 14}" fill="{c["ink"]}">{value:.1f}</text>')
    return "\n".join(out + ["</svg>", ""])


for name, colors in THEMES.items():
    (Path(__file__).resolve().parent.parent / f"docs/img/benchmark-{name}.svg").write_text(draw(colors))
