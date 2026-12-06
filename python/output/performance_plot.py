"""Render a dependency-free SVG graph from performance_runs.csv."""

import csv
import html
from pathlib import Path


HERE = Path(__file__).resolve().parent
SOURCE = HERE / "performance_runs.csv"
DESTINATION = HERE / "performance_runs.svg"
COLORS = ("#2563eb", "#16a34a", "#ea580c", "#9333ea", "#0891b2")


def load_measurements():
    values = {}
    units = {}
    with SOURCE.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            name = row["measurement"]
            values.setdefault(name, []).append((int(row["run"]), float(row["value"])))
            units[name] = row["unit"]
    for name in values:
        values[name].sort()
    return values, units


def svg_text(x, y, value, size=14, color="#172033", weight="normal"):
    return (
        f'<text x="{x}" y="{y}" font-family="Arial, sans-serif" '
        f'font-size="{size}" fill="{color}" font-weight="{weight}">'
        f"{html.escape(value)}</text>"
    )


def create_graph():
    values, units = load_measurements()
    row_height = 112
    width = 1000
    height = 95 + row_height * len(values)
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        svg_text(28, 36, "P2P UDP integration performance", 23, weight="bold"),
        svg_text(28, 61, "Three localhost runs; each metric uses its own horizontal scale", 14, "#586174"),
    ]

    top = 82
    for row_index, (name, samples) in enumerate(values.items()):
        y = top + row_index * row_height
        numbers = [value for _, value in samples]
        low, high = min(numbers), max(numbers)
        span = high - low
        pad = max(span * 0.35, abs(high) * 0.04, 0.01)
        scale_min, scale_max = low - pad, high + pad
        chart_left, chart_right = 400, 950
        chart_width = chart_right - chart_left
        mean = sum(numbers) / len(numbers)
        parts.extend([
            f'<line x1="28" y1="{y + row_height - 4}" x2="972" y2="{y + row_height - 4}" stroke="#e5e7eb"/>',
            svg_text(28, y + 24, name, 16, weight="bold"),
            svg_text(28, y + 46, f"Unit: {units[name]}", 12, "#586174"),
        ])
        for tick in range(5):
            x = chart_left + chart_width * tick / 4
            tick_value = scale_min + (scale_max - scale_min) * tick / 4
            parts.append(f'<line x1="{x:.1f}" y1="{y + 18}" x2="{x:.1f}" y2="{y + 75}" stroke="#e5e7eb"/>')
            parts.append(svg_text(x - 18, y + 91, f"{tick_value:.2f}", 10, "#6b7280"))

        def plot_x(value):
            return chart_left + (value - scale_min) / (scale_max - scale_min) * chart_width

        parts.append(f'<line x1="{plot_x(low):.1f}" y1="{y + 47}" x2="{plot_x(high):.1f}" y2="{y + 47}" stroke="#475569" stroke-width="3"/>')
        for point_index, (run, value) in enumerate(samples):
            color = COLORS[(run - 1) % len(COLORS)]
            cy = y + 31 + point_index * 17
            x = plot_x(value)
            parts.append(f'<circle cx="{x:.1f}" cy="{cy}" r="6" fill="{color}"/>')
            parts.append(svg_text(660, cy + 4, f"Run {run}: {value:.3f}", 11, color))
        mean_x = plot_x(mean)
        parts.append(f'<line x1="{mean_x:.1f}" y1="{y + 17}" x2="{mean_x:.1f}" y2="{y + 77}" stroke="#111827" stroke-width="2" stroke-dasharray="4 3"/>')
        parts.append(svg_text(28, y + 76, f"Mean {mean:.3f}; range {low:.3f}–{high:.3f}", 12, "#334155"))

    parts.append("</svg>")
    DESTINATION.write_text("\n".join(parts), encoding="utf-8")
    print(f"Wrote {DESTINATION}")
    create_png(values, units)


def create_png(values, units):
    """Create an optional report-ready PNG when matplotlib is installed."""
    try:
        import matplotlib.pyplot as plt
    except ImportError:
        return

    names = list(values)
    figure, axes = plt.subplots(len(names), 1, figsize=(10, 11), constrained_layout=True)
    if len(names) == 1:
        axes = [axes]
    for axis, name in zip(axes, names):
        samples = values[name]
        numbers = [value for _, value in samples]
        mean = sum(numbers) / len(numbers)
        low, high = min(numbers), max(numbers)
        axis.hlines(0, low, high, color="#475569", linewidth=3, label="Observed range")
        for point_index, (run, value) in enumerate(samples):
            axis.scatter(value, (point_index - 1) * 0.12, s=55, color=COLORS[(run - 1) % len(COLORS)], label=f"Run {run}")
        axis.axvline(mean, color="#111827", linestyle="--", linewidth=1.5, label=f"Mean {mean:.3f}")
        axis.set_title(name, loc="left", fontsize=11, fontweight="bold")
        axis.set_xlabel(units[name])
        axis.set_yticks([])
        axis.grid(axis="x", color="#e5e7eb")
        axis.legend(loc="upper right", fontsize=8, ncol=4)
        axis.margins(x=0.18, y=0.5)

    figure.suptitle("P2P UDP integration performance — 3 localhost runs", fontsize=15, fontweight="bold")
    png_path = HERE / "performance_runs.png"
    figure.savefig(png_path, dpi=160, bbox_inches="tight")
    plt.close(figure)
    print(f"Wrote {png_path}")


if __name__ == "__main__":
    create_graph()
