"""Render docs/resolution_time_by_service.png for the README.

Data (docs/resolution_time_by_service.csv) comes from the warehouse:

    psql -tA -F, postgresql://airflow:airflow@localhost:5433/sf_issues -c "
      SELECT service_name, count(*),
             round((percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_to_close))::numeric, 1)
      FROM staging.sf311_requests WHERE requested_at < '2026-12-01'
      GROUP BY 1 ORDER BY 2 DESC LIMIT 8" > docs/resolution_time_by_service.csv

Run: pip install matplotlib && python docs/make_chart.py docs/resolution_time_by_service.csv docs/resolution_time_by_service.png
"""
import csv, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

src, out = sys.argv[1], sys.argv[2]
rows = [(n, int(c), float(m)) for n, c, m in csv.reader(open(src))]
rows.sort(key=lambda r: r[2])  # fastest at bottom, slowest on top

TEXT, TEXT2, GRID, BAR = "#191919", "#666666", "#e6e6e6", "#257de0"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": TEXT})

fig, ax = plt.subplots(figsize=(8, 4.2), dpi=200)
ys = range(len(rows))
xmax = max(r[2] for r in rows) * 1.25
bar_h = 0.55
for y, (name, n, med) in zip(ys, rows):
    # rounded data-end, square at the baseline: rounded box plus a square patch over its left end
    ax.add_patch(FancyBboxPatch((0, y - bar_h / 2), med, bar_h,
                 boxstyle=f"round,pad=0,rounding_size={min(med, xmax*0.006)}",
                 mutation_aspect=bar_h / (xmax * 0.012) if med > 0 else 1,
                 fc=BAR, ec="none"))
    ax.add_patch(plt.Rectangle((0, y - bar_h / 2), min(med, xmax * 0.01), bar_h, fc=BAR, ec="none"))
    label = f"{med:g} h" if med < 48 else f"{med:.0f} h  ({med/24:.0f} days)"
    ax.text(med + xmax * 0.012, y, label, va="center", ha="left", color=TEXT, fontsize=9.5)

ax.set_yticks(list(ys), [f"{n}  " for n, _, _ in rows], color=TEXT)
ax.set_xlim(0, xmax)
ax.set_ylim(-0.6, len(rows) - 0.4)
ax.set_xticks([0, 100, 200, 300, 400, 500])
ax.tick_params(axis="x", colors=TEXT2, length=0, labelsize=9)
ax.tick_params(axis="y", length=0)
ax.set_xlabel("Median hours from request to close", color=TEXT2, fontsize=9)
ax.grid(axis="x", color=GRID, linewidth=1)
ax.set_axisbelow(True)
for s in ax.spines.values():
    s.set_visible(False)
ax.axvline(0, color="#bdbdbd", linewidth=1)

fig.suptitle("Tree maintenance takes ~400× longer to close than a blocked sidewalk",
             x=0.015, ha="left", fontsize=12, fontweight="bold", color=TEXT, y=0.985)
fig.text(0.015, 0.915, "Median time to close, 8 most-requested SF 311 service types, Jan 2025 – Nov 2026 (1.68M requests)",
         ha="left", fontsize=9, color=TEXT2)
fig.text(0.015, 0.015, "Source: DataSF 311 Cases (vw6y-z8j6), via this pipeline's staging.sf311_requests",
         ha="left", fontsize=7.5, color=TEXT2)
fig.tight_layout(rect=(0, 0.04, 1, 0.92))
fig.savefig(out, facecolor="white")
