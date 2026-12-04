"""Charts for the report, from the evaluator's CSVs and the job's event output.

Usage:
    python charts/make_charts.py [out dir] [charts dir]

    out dir     a job output folder, e.g. out/replay (default). Reads
                <out dir>/results/*.csv and <out dir>/events (Parquet).
    charts dir  where PNGs go (default: results/charts)

Needs Python 3.8+, pandas, matplotlib and pyarrow.

Colors: the first three slots of a validated categorical palette (blue, orange,
aqua; adjacent-pair colorblind separation checked). Orange and aqua are below
3:1 contrast on white, so every line and dot also has a text label.
"""
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
RULE_COLOR = {"drain_rate": BLUE, "low_count": ORANGE}
RULE_LABEL = {"drain_rate": "Drain-rate rule", "low_count": "Low-count rule (baseline)"}
TZ = "America/New_York"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 9,
    "text.color": INK,
    "axes.labelcolor": INK2,
    "axes.edgecolor": GRID,
    "axes.linewidth": 0.8,
    "axes.grid": True,
    "grid.color": GRID,
    "grid.linewidth": 0.6,
    "axes.axisbelow": True,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "xtick.color": INK2,
    "ytick.color": INK2,
    "xtick.major.size": 0,
    "ytick.major.size": 0,
    "legend.frameon": False,
    "legend.labelcolor": INK2,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.dpi": 200,
})


def title(ax, text, sub=None):
    ax.set_title(text, loc="left", fontsize=11, color=INK, pad=18 if sub else 8)
    if sub:
        ax.text(0, 1.02, sub, transform=ax.transAxes, fontsize=8.5, color=INK2, va="bottom")


def time_axis(ax):
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%-I:%M %p" if os.name != "nt" else "%#I:%M %p"))


def end_label(ax, x, y, text, dy=0):
    ax.annotate(text, (x, y), xytext=(6, dy), textcoords="offset points",
                fontsize=8.5, color=INK, va="center")


def save(fig, out, name):
    path = os.path.join(out, name)
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
    print("wrote", path)


def citywide(res, out):
    df = pd.read_csv(os.path.join(res, "citywide.csv"), parse_dates=["window_start", "window_end"])
    if df.empty:
        return
    x = df["window_end"]

    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    ax.plot(x, df["rider_bikes_removed"], color=BLUE, lw=1.6, label="Taken by riders")
    ax.plot(x, df["rider_bikes_added"], color=ORANGE, lw=1.6, label="Returned by riders")
    gap = max(df["rider_bikes_removed"].max(), df["rider_bikes_added"].max()) * 0.03
    a, b = df["rider_bikes_removed"].iloc[-1], df["rider_bikes_added"].iloc[-1]
    hi, lo = (0, 1) if a >= b else (1, 0)
    end_label(ax, x.iloc[-1], a, "Taken", dy=5 if hi == 0 else -5)
    end_label(ax, x.iloc[-1], b, "Returned", dy=5 if hi == 1 else -5)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Bikes per 15 minutes")
    time_axis(ax)
    ax.legend(loc="upper left", bbox_to_anchor=(0, -0.12), ncol=2)
    title(ax, "Citywide rider activity",
          "Bikes taken and returned by riders in sliding 15-minute windows (every 5 min), from the streaming window query")
    save(fig, out, "citywide_riders.png")

    fig, ax = plt.subplots(figsize=(7.5, 3.0))
    series = [("bikes_disabled", BLUE, "Marked disabled"),
              ("bikes_reactivated", ORANGE, "Back in service"),
              ("van_bikes_added", AQUA, "Added by vans")]
    for col, c, lab in series:
        ax.plot(x, df[col], color=c, lw=1.6, label=lab)
        end_label(ax, x.iloc[-1], df[col].iloc[-1], lab)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Bikes per 15 minutes")
    time_axis(ax)
    ax.legend(loc="upper left", bbox_to_anchor=(0, -0.12), ncol=3)
    title(ax, "Operator and maintenance activity",
          "Changes classified by cause (free docks and disabled bikes in the same minute)")
    save(fig, out, "citywide_operator.png")


def rules(res, out, subset="all"):
    s = pd.read_csv(os.path.join(res, "summary.csv"))
    s = s[s["empty_outs_counted"] == subset]
    if s.empty:
        return
    metrics = [("precision", "Precision", "share of alerts\nfollowed by an empty-out"),
               ("recall", "Recall", "share of empty-outs\nwarned in time")]
    fig, ax = plt.subplots(figsize=(7.5, 2.6))
    for i, (m, lab, _) in enumerate(metrics):
        for j, (_, r) in enumerate(s.iterrows()):
            y = i + (-0.15 if j == 0 else 0.15)
            c = RULE_COLOR.get(r["rule"], INK2)
            ax.plot([r[m + "_lo95"], r[m + "_hi95"]], [y, y], color=c, lw=1.6, solid_capstyle="round")
            ax.scatter([r[m]], [y], s=42, color=c, edgecolor="white", linewidth=1.5, zorder=3,
                       label=RULE_LABEL.get(r["rule"], r["rule"]) if i == 0 else None)
            ax.annotate(f"{r[m]:.2f}", (r[m + "_hi95"], y), xytext=(6, 0), textcoords="offset points",
                        va="center", fontsize=8.5, color=INK)
    ax.set_yticks(range(len(metrics)))
    ax.set_yticklabels([f"{lab}\n{d}" for _, lab, d in metrics], fontsize=8.5, color=INK)
    ax.set_ylim(-0.6, len(metrics) - 0.4)
    ax.invert_yaxis()
    ax.set_xlim(0, max(0.5, s[["precision_hi95", "recall_hi95"]].max().max() * 1.25))
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Proportion (dot) with 95% Wilson interval (line)")
    ax.legend(loc="upper left", bbox_to_anchor=(0, -0.25), ncol=2)
    title(ax, "Which rule warns better?",
          f"Alerts scored against stations running empty within 20 minutes (empty-outs: {subset})")
    save(fig, out, "rules_precision_recall.png")

    fig, ax = plt.subplots(figsize=(7.5, 2.0))
    for j, (_, r) in enumerate(s.iterrows()):
        c = RULE_COLOR.get(r["rule"], INK2)
        ax.plot([r["lead_p25_min"], r["lead_p75_min"]], [j, j], color=c, lw=1.6, solid_capstyle="round")
        ax.scatter([r["lead_median_min"]], [j], s=42, color=c, edgecolor="white", linewidth=1.5, zorder=3)
        ax.annotate(f"median {r['lead_median_min']:.0f} min", (r["lead_p75_min"], j), xytext=(6, 0),
                    textcoords="offset points", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(range(len(s)))
    ax.set_yticklabels([RULE_LABEL.get(r, r) for r in s["rule"]], fontsize=8.5, color=INK)
    ax.set_ylim(-0.6, len(s) - 0.4)
    ax.invert_yaxis()
    ax.set_xlim(0, 22)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Minutes of warning before the station ran empty (dot: median, line: middle half)")
    title(ax, "How much warning do correct alerts give?")
    save(fig, out, "rules_lead_time.png")


def by_bikes(res, out):
    b = pd.read_csv(os.path.join(res, "by_bikes_at_alert.csv"))
    if b.empty:
        return
    b = b.iloc[::-1].reset_index(drop=True)
    fig, ax = plt.subplots(figsize=(7.5, 2.2))
    for i, r in b.iterrows():
        c = RULE_COLOR.get(r["rule"], INK2)
        ax.barh(i, r["precision"], height=0.55, color=c)
        ax.annotate(f"{r['precision']:.2f}  ({int(r['hits'])} of {int(r['alerts'])} alerts)",
                    (r["precision"], i), xytext=(6, 0), textcoords="offset points",
                    va="center", fontsize=8.5, color=INK)
    ax.set_yticks(range(len(b)))
    ax.set_yticklabels([f"{RULE_LABEL.get(r, r).split(' (')[0]}, {k} bikes"
                        for r, k in zip(b["rule"], b["bikes_at_alert"])], fontsize=8.5, color=INK)
    ax.set_xlim(0, max(0.4, b["precision"].max() * 1.6))
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Precision: share of alerts followed by an empty-out within 20 minutes")
    title(ax, "Precision by bikes left when the alert fired")
    save(fig, out, "precision_by_bikes.png")


def read_events(events_dir):
    ev = pd.read_parquet(events_dir, columns=["kind", "rule", "station_id", "time", "bikes"])
    t = pd.to_datetime(ev["time"])
    if t.dt.tz is None:
        t = t.dt.tz_localize("UTC")
    ev["time"] = t.dt.tz_convert(TZ).dt.tz_localize(None)
    return ev


def station_timeline(res, events_dir, out):
    hits = pd.read_csv(os.path.join(res, "hits.csv"), parse_dates=["alert_time", "empty_time"])
    hits = hits[(hits["rule"] == "drain_rate") & (hits["bikes"] >= 4)]
    if hits.empty or not os.path.isdir(events_dir):
        return
    ev = read_events(events_dir)
    changes = ev[ev["kind"] == "change"]
    n_changes = changes.groupby("station_id").size()
    hits = hits.assign(n=hits["station_id"].map(n_changes).fillna(0))
    h = hits.sort_values(["lead_min", "n"], ascending=False).iloc[0]

    t0 = h["alert_time"] - pd.Timedelta(minutes=45)
    t1 = h["empty_time"] + pd.Timedelta(minutes=20)
    st = changes[(changes["station_id"] == h["station_id"])].sort_values("time")
    before = st[st["time"] < t0].tail(1)
    st = pd.concat([before, st[(st["time"] >= t0) & (st["time"] <= t1)]])
    if st.empty:
        return
    xs = [t0] + list(st["time"]) + [t1]
    ys = [st["bikes"].iloc[0]] + list(st["bikes"]) + [st["bikes"].iloc[-1]]

    fig, ax = plt.subplots(figsize=(7.5, 3.2))
    ax.step(xs, ys, where="post", color=BLUE, lw=1.6)
    ymax = max(ys) + 2
    for t, lab in [(h["alert_time"], f"Alert: {int(h['bikes'])} bikes,\n~{h['minutes_to_empty']:.0f} min to empty"),
                   (h["empty_time"], f"Empty\n{h['lead_min']:.0f} min later")]:
        ax.axvline(t, color=INK2, lw=0.9, ls=(0, (3, 3)))
        ax.annotate(lab, (t, ymax), xytext=(4, -2), textcoords="offset points",
                    fontsize=8.5, color=INK, va="top")
    ax.set_xlim(t0, t1)
    ax.set_ylim(0, ymax)
    ax.yaxis.get_major_locator().set_params(integer=True)
    ax.set_ylabel("Bikes available")
    time_axis(ax)
    title(ax, f"One warning, start to finish: {h['name']}",
          "Bikes available at the station; the drain-rate rule fired before it ran empty")
    save(fig, out, "station_example.png")


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.join("out", "replay")
    charts = sys.argv[2] if len(sys.argv) > 2 else os.path.join("results", "charts")
    res = os.path.join(out_dir, "results")
    os.makedirs(charts, exist_ok=True)
    citywide(res, charts)
    rules(res, charts)
    by_bikes(res, charts)
    station_timeline(res, os.path.join(out_dir, "events"), charts)


if __name__ == "__main__":
    main()
