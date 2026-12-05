"""Charts for the phase 2 report (SUBWAY.md).

Usage:
    python charts/make_subway_charts.py [subway out dir] [charts dir]

    subway out dir  e.g. out/subway-replay (default). Reads <dir>/results/*.csv and
                    <dir>/passages (Parquet). Also data/subway/static/gtfs for station order.
    charts dir      where PNGs go (default: results/subway/charts)

Needs Python 3.8+, pandas, matplotlib and pyarrow. Same palette and style as
make_charts.py (validated categorical slots: blue, orange, aqua).
"""
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from make_charts import AQUA, BLUE, GRID, INK, INK2, ORANGE, TZ, save, time_axis  # noqa: E402

EXPLAINED = {"unplanned": ("Matches an unplanned MTA alert", BLUE),
             "planned": ("Planned work", ORANGE),
             "none": ("No alert", AQUA)}
GTFS = os.path.join("data", "subway", "static", "gtfs")


def title(ax, text, sub=None):
    """Title and subtitle, spaced in points so tall charts don't overlap them."""
    ax.set_title(text, loc="left", fontsize=11, color=INK, pad=20 if sub else 8)
    if sub:
        ax.annotate(sub, (0, 1), xycoords="axes fraction", xytext=(0, 5), textcoords="offset points",
                    fontsize=8.5, color=INK2, va="bottom")


def legend_below(ax, fig, handles=None, ncol=2, gap_in=0.55):
    """Legend a fixed distance below the axes, whatever the figure height."""
    h = ax.get_position().height * fig.get_figheight()
    kw = {"handles": handles} if handles else {}
    ax.legend(loc="upper left", bbox_to_anchor=(0, -gap_in / h), ncol=ncol, **kw)


def local(series):
    t = pd.to_datetime(series)
    if t.dt.tz is None:
        t = t.dt.tz_localize("UTC")
    return t.dt.tz_convert(TZ).dt.tz_localize(None)


def headway_check(res, out):
    h = pd.read_csv(os.path.join(res, "headway_check.csv"))
    if h.empty:
        return
    h = h[h["gaps"] >= 20].sort_values("route_id").reset_index(drop=True)
    fig, ax = plt.subplots(figsize=(7.5, 3.2))
    x = range(len(h))
    ax.vlines(x, h[["observed_median_min", "scheduled_median_min"]].min(axis=1),
              h[["observed_median_min", "scheduled_median_min"]].max(axis=1), color=GRID, lw=2)
    ax.scatter(x, h["scheduled_median_min"], s=40, color=ORANGE, edgecolor="white", lw=1.5, zorder=3,
               label="Scheduled (timetable)")
    ax.scatter(x, h["observed_median_min"], s=40, color=BLUE, edgecolor="white", lw=1.5, zorder=3,
               label="Observed (passages from the live feed)")
    ax.set_xticks(list(x))
    ax.set_xticklabels(h["route_id"], color=INK)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Median minutes between trains")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left", bbox_to_anchor=(0, -0.1), ncol=2)
    title(ax, "Does the job see the trains the timetable promises?",
          "Median gap between consecutive trains at a platform, by route (routes with 20+ gaps)")
    save(fig, out, "headway_check.png")


def episodes_timeline(res, out):
    e = pd.read_csv(os.path.join(res, "episodes.csv"), parse_dates=["start", "detected", "end"])
    r = pd.read_csv(os.path.join(res, "recall.csv"), parse_dates=["created", "first_detected"])
    if e.empty and r.empty:
        return
    routes = sorted(set(e["route_id"].astype(str)) |
                    {x for rs in r["routes"].dropna().astype(str) for x in rs.split(",")})
    y = {rt: i for i, rt in enumerate(routes)}
    fig, ax = plt.subplots(figsize=(7.5, max(2.6, 0.32 * len(routes) + 1.2)))
    handles = []
    for kind, (label, color) in EXPLAINED.items():
        sub = e[e["explained_by"] == kind]
        for _, row in sub.iterrows():
            width = max((row["end"] - row["detected"]).total_seconds(), 60) / 86400  # at least 1 min
            ax.barh(y[str(row["route_id"])], width,
                    left=row["detected"], height=0.55, color=color)
        if not sub.empty:
            handles.append(Patch(color=color, label=f"{label} ({len(sub)})"))
    for _, a in r.iterrows():
        for rt in str(a["routes"]).split(","):
            if rt in y:
                ax.scatter(a["created"], y[rt], marker="v", s=46, color=INK, zorder=4)
    handles.append(ax.scatter([], [], marker="v", s=46, color=INK, label="MTA posts an unplanned alert"))
    ax.set_yticks(list(y.values()))
    ax.set_yticklabels(list(y.keys()), color=INK)
    ax.invert_yaxis()
    ax.grid(axis="y", visible=False)
    time_axis(ax)
    legend_below(ax, fig, handles, ncol=2, gap_in=0.4)
    title(ax, "Detected incidents and MTA alerts, by route",
          "Bars: incident episodes from detection to the last overdue platform; triangles: new alerts")
    save(fig, out, "episodes_timeline.png")


def stop_order(route, direction):
    """Platforms of the route in travel order, from the longest scheduled trip."""
    trips = pd.read_csv(os.path.join(GTFS, "trips.txt"), usecols=["route_id", "trip_id", "service_id"])
    trips = trips[(trips["route_id"] == route) & (trips["service_id"] == "Weekday")]
    st = pd.read_csv(os.path.join(GTFS, "stop_times.txt"), usecols=["trip_id", "stop_id", "stop_sequence"])
    st = st[st["trip_id"].isin(trips["trip_id"]) & st["stop_id"].str.endswith(direction)]
    if st.empty:
        return [], {}
    longest = st.groupby("trip_id").size().idxmax()
    order = st[st["trip_id"] == longest].sort_values("stop_sequence")["stop_id"].tolist()
    stops = pd.read_csv(os.path.join(GTFS, "stops.txt"), usecols=["stop_id", "stop_name"])
    return order, dict(zip(stops["stop_id"], stops["stop_name"]))


def string_chart(res, passages_dir, out):
    """Train passages by time (x) and station (y) for the largest episode's route and
    direction. Each train is a line; a disruption is a hole."""
    e = pd.read_csv(os.path.join(res, "episodes.csv"), parse_dates=["start", "detected", "end"])
    if e.empty or not os.path.isdir(passages_dir):
        return
    ep = e.sort_values(["platforms", "duration_min"], ascending=False).iloc[0]
    route, direction = str(ep["route_id"]), str(ep["direction"])
    order, names = stop_order(route, direction)
    if not order:
        return
    p = pd.read_parquet(passages_dir, columns=["route_id", "stop_id", "time", "trip_key"])
    p = p[(p["route_id"] == route) & p["stop_id"].isin(order)].copy()
    p["time"] = local(p["time"])
    t0 = ep["detected"] - pd.Timedelta(minutes=60)
    t1 = ep["end"] + pd.Timedelta(minutes=30)
    p = p[(p["time"] >= t0) & (p["time"] <= t1)]
    pos = {s: i for i, s in enumerate(order)}
    p["y"] = p["stop_id"].map(pos)

    fig, ax = plt.subplots(figsize=(7.5, max(3.5, 0.17 * len(order) + 1.5)))
    for _, g in p.sort_values("time").groupby("trip_key"):
        ax.plot(g["time"], g["y"], color=BLUE, lw=1.0, marker="o", ms=1.8)
    flagged = set(str(ep["stops"]).split())
    for s in flagged:
        if s in pos:
            ax.axhspan(pos[s] - 0.4, pos[s] + 0.4, color=ORANGE, alpha=0.18, lw=0)
    ax.axvline(ep["detected"], color=INK2, lw=0.9, ls=(0, (3, 3)))
    ax.annotate("Detected", (ep["detected"], 0), xytext=(4, 4), textcoords="offset points",
                fontsize=8.5, color=INK, va="bottom")
    ticks = list(range(len(order)))
    ax.set_yticks(ticks)
    ax.set_yticklabels([names.get(order[i], order[i]).split(" (")[0][:26] for i in ticks], fontsize=6.5, color=INK)
    ax.invert_yaxis()
    ax.set_xlim(t0, t1)
    ax.grid(axis="y", visible=False)
    time_axis(ax)
    title(ax, f"The {route} train, {'northbound' if direction == 'N' else 'southbound'}: "
              f"every passage, {ep['detected']:%I:%M %p}".replace(" 0", " "),
          "Each line is one train moving down the line; shaded rows are platforms flagged overdue")
    save(fig, out, "string_chart.png")


def bike_effect(res, out):
    path = os.path.join(res, "bike_effect.csv")
    if not os.path.exists(path):
        return
    b = pd.read_csv(path, parse_dates=["detected"])
    b = b[b["near_docks"] > 0].dropna(subset=["taken_lift"])
    if b.empty:
        return
    b = b.sort_values("detected").reset_index(drop=True)
    fig, ax = plt.subplots(figsize=(7.5, max(2.4, 0.3 * len(b) + 1.2)))
    for kind, (label, color) in EXPLAINED.items():
        sub = b[b["explained_by"] == kind]
        if not sub.empty:
            ax.scatter(sub["taken_lift"], sub.index, s=40, color=color, edgecolor="white", lw=1.5,
                       zorder=3, label=label)
    ax.axvline(1.0, color=INK2, lw=0.9)
    ax.annotate("no effect", (1.0, len(b) - 0.5), xytext=(4, 0), textcoords="offset points",
                fontsize=8, color=INK2)
    ax.set_yticks(range(len(b)))
    ax.set_yticklabels([f"{r} {d:%I:%M %p}".replace(" 0", " ") + f"  ({int(n)} docks)"
                        for r, d, n in zip(b["route_id"], b["detected"], b["near_docks"])],
                       fontsize=8, color=INK)
    ax.invert_yaxis()
    ax.set_xlim(left=0)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Rider pickups near the platforms, during vs the hour before, relative to all docks")
    legend_below(ax, fig, ncol=3, gap_in=0.6)
    title(ax, "Do riders switch to bikes near a disruption?")
    save(fig, out, "bike_effect.png")


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.join("out", "subway-replay")
    charts = sys.argv[2] if len(sys.argv) > 2 else os.path.join("results", "subway", "charts")
    res = os.path.join(out_dir, "results")
    os.makedirs(charts, exist_ok=True)
    headway_check(res, charts)
    episodes_timeline(res, charts)
    string_chart(res, os.path.join(out_dir, "passages"), charts)
    bike_effect(res, charts)


if __name__ == "__main__":
    main()
