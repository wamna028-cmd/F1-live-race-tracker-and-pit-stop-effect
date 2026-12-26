"""Draws docs/architecture.png (matches docker-compose.yml). Run: python scripts/make_architecture_diagram.py"""
import pathlib

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "architecture.png"
BLUE, ORANGE, RED, INK = "#2f5fa7", "#d9801f", "#c0392b", "#1b1f2a"
FILL = {"src": "#ffffff", "svc": "#fff3c4", "work": "#d6f0df", "store": "#dbe8fb", "mon": "#ffe7c7", "ui": "#ffffff", "dlq": "#fde0dd"}

fig, ax = plt.subplots(figsize=(14, 7.8), dpi=160)
ax.set_xlim(0, 18.6)
ax.set_ylim(0, 10.2)
ax.axis("off")


def box(x, y, w, h, title, sub, kind):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.15", fc=FILL[kind], ec=INK, lw=1.2))
    ax.text(x + w / 2, y + h * 0.64, title, ha="center", va="center", fontsize=9.5, fontweight="bold", color=INK)
    ax.text(x + w / 2, y + h * 0.30, sub, ha="center", va="center", fontsize=7, color="#555")


def path(pts, color=BLUE, ls="-", label=None, at=0, dx=0.0, dy=0.12, ha="left"):
    xs, ys = zip(*pts)
    if len(pts) > 2:
        ax.plot(xs[:-1], ys[:-1], color=color, lw=1.6, ls=ls, solid_capstyle="round")
    ax.add_patch(FancyArrowPatch(pts[-2], pts[-1], arrowstyle="-|>", mutation_scale=12, color=color, lw=1.6, ls=ls, shrinkA=0, shrinkB=0))
    if label:
        a, b = pts[at], pts[at + 1]
        ax.text((a[0] + b[0]) / 2 + dx, (a[1] + b[1]) / 2 + dy, label, fontsize=7, color=color, ha=ha, style="italic")


# sources
box(0.3, 7.5, 2.7, 0.9, "OpenF1 API", "laps, pits, stints, positions", "src")
box(0.3, 6.3, 2.7, 0.9, "Jolpica-F1 API", "results, standings", "src")
box(0.3, 5.1, 2.7, 0.9, "CSV inbox folder", "past race laps", "src")
# pipeline
box(4.0, 5.6, 2.6, 1.6, "Ingestor", "cron every 5 min (run-once job)", "svc")
box(7.8, 8.2, 2.6, 1.0, "Staging", "raw files, saved as received", "store")
box(7.8, 5.6, 2.6, 1.6, "RabbitMQ", "queue: batches.raw", "svc")
box(7.0, 3.2, 2.4, 1.1, "Dead-letter queue", "batches.dead", "dlq")
box(11.6, 5.6, 2.6, 1.6, "Workers x4", "validate, clean, derive", "work")
box(12.6, 3.2, 2.2, 1.1, "Redis", "pub/sub events", "store")
box(15.0, 7.8, 2.9, 1.0, "PostgreSQL", "laps, pit_stops, results,\nrejected_rows, dead letters", "store")
box(15.0, 5.6, 2.9, 1.4, "API", "REST + WebSocket", "work")
box(15.0, 3.2, 2.9, 1.1, "Race UI", "nginx dashboard", "ui")
# monitoring
box(4.0, 0.7, 2.6, 1.0, "Pushgateway", "ingestor pushes its metrics", "mon")
box(9.0, 0.7, 3.6, 1.0, "Prometheus", "scrapes every 15 s", "mon")
box(14.0, 0.7, 2.6, 1.0, "Grafana", "health dashboard + alerts", "mon")

# data flow (blue)
for y in (7.95, 6.75, 5.55):
    path([(3.0, y), (4.0, 6.9 if y > 7 else 6.4 if y > 6 else 5.9)])
path([(5.3, 7.2), (5.3, 8.7), (7.8, 8.7)], label="raw file", at=1, dy=0.12)
path([(6.6, 6.4), (7.8, 6.4)], label="1 msg / batch", dy=0.15, dx=-0.55)
path([(10.4, 8.7), (12.9, 8.7), (12.9, 7.2)], label="workers read the file", at=0, dx=-1.1, dy=0.12)
path([(10.4, 6.4), (11.6, 6.4)], label="consume", dy=0.15, dx=-0.5)
path([(14.2, 6.8), (15.0, 8.2)], label="upsert", dx=-0.2, dy=0.05, ha="right")
path([(13.7, 5.6), (13.7, 4.3)], label="event", dx=0.1, dy=0)
path([(14.8, 3.9), (15.3, 5.6)])
path([(16.4, 7.8), (16.4, 7.0)])
path([(16.4, 5.6), (16.4, 4.3)], label="live push", dx=0.1, dy=0)
# retries / dead letters (red dashed)
path([(8.6, 5.6), (8.6, 4.3)], color=RED, ls="--", label="3 failures", dx=0.1, dy=0)
# monitoring (orange)
path([(5.3, 5.6), (5.3, 1.7)], color=ORANGE, label="push metrics", dx=0.1, dy=0)
path([(6.6, 1.2), (9.0, 1.2)], color=ORANGE)
path([(10.0, 5.6), (10.0, 1.7)], color=ORANGE, label="RabbitMQ :15692", dx=0.1, dy=0)
path([(11.9, 5.6), (11.9, 1.7)], color=ORANGE, label="worker /metrics", dx=0.1, dy=-1.2)
path([(12.6, 1.2), (14.0, 1.2)], color=ORANGE)

ax.text(0.3, 9.85, "PitWall architecture (every box is a container, started with: docker compose up)", fontsize=12, fontweight="bold", color=INK)
ax.plot([0.3, 1.0], [9.35, 9.35], color=BLUE, lw=1.8); ax.text(1.1, 9.28, "data flow", fontsize=8)
ax.plot([2.4, 3.1], [9.35, 9.35], color=ORANGE, lw=1.8); ax.text(3.2, 9.28, "monitoring", fontsize=8)
ax.plot([4.5, 5.2], [9.35, 9.35], color=RED, lw=1.8, ls="--"); ax.text(5.3, 9.28, "retry / dead letter", fontsize=8)

OUT.parent.mkdir(exist_ok=True)
fig.savefig(OUT, bbox_inches="tight", facecolor="white")
print("wrote", OUT)
