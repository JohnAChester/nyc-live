# John Chester | CISC 5950 Big Data Computing | Phase 2 (subway) | 12/4/2026
#
# subway_bike_control.py: a check of the bike effect (SUBWAY.md) with a second control,
# added after the main measure was seen (not pre-registered).
#
# EvaluateSubway's bike lift compares docks near an episode's platforms with ALL docks in the
# city. Docks near the subway are mostly in Manhattan, whose evening may decline differently
# from the city's, so this recomputes the lift against docks within radius of ANY subway
# platform that are not near the episode's own platforms. Same episodes, windows and per-minute
# pooling as EvaluateSubway. The bootstrap resamples episodes; episodes overlap in time and
# docks, so its interval is narrower than it should be.
#
# Usage (from final-project\):
#   python charts/subway_bike_control.py <EvaluateSubway output dir, run with bikeEvents=>
#       [bikeEvents=out/live/events] [stationInfo=data/station_information/station_information-2026-12-04.json]
#       [radiusM=400]
# Writes <dir>/bike_effect_subway_control.txt

import json
import sys

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

out_dir = sys.argv[1]
kv = dict(a.split("=", 1) for a in sys.argv[2:])
events_dir = kv.get("bikeEvents", "out/live/events")
info = kv.get("stationInfo", "data/station_information/station_information-2026-12-04.json")
radius = float(kv.get("radiusM", 400))


def meters(la1, lo1, la2, lo2):
    la1, lo1, la2, lo2 = map(np.radians, (la1, lo1, la2, lo2))
    a = np.sin((la2 - la1) / 2) ** 2 + np.cos(la1) * np.cos(la2) * np.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371000 * np.arcsin(np.sqrt(a))


plat = pd.read_csv("data/subway/schedule/platforms.csv")
docks = pd.DataFrame(json.load(open(info))["data"]["stations"])[["station_id", "lat", "lon"]]
dist = meters(plat.lat.values[:, None], plat.lon.values[:, None], docks.lat.values[None, :], docks.lon.values[None, :])
near = {s: set(docks.station_id.values[dist[i] <= radius]) for i, s in enumerate(plat.stop_id)}
subway_docks = set().union(*near.values())

ev = ds.dataset(events_dir, format="parquet").to_table(
    columns=["kind", "cause", "station_id", "time", "delta"]).to_pandas()
ev = ev[(ev.kind == "change") & (ev.cause == "riders")].copy()
# Parquet stores UTC instants; the evaluation's CSVs are New York local time
ev["time"] = pd.to_datetime(ev.time, utc=True).dt.tz_convert("America/New_York").dt.tz_localize(None)
ev["taken"] = (-ev.delta).clip(lower=0)
ev["returned"] = ev.delta.clip(lower=0)

eff = pd.read_csv(f"{out_dir}/bike_effect.csv", parse_dates=["pre_start", "detected", "during_end"])
stops = pd.read_csv(f"{out_dir}/episodes.csv").set_index("episode_id").stops

rows = []
for _, r in eff.iterrows():
    nd = set().union(*(near.get(s, set()) for s in stops[r.episode_id].split()))
    ctl = subway_docks - nd
    w = ev[(ev.time >= r.pre_start) & (ev.time <= r.during_end)]
    before = w.time < r.detected
    row = {"explained_by": str(r.explained_by)}
    for k in ("taken", "returned"):
        for name, docks_in in (("near", nd), ("ctl", ctl)):
            m = w.station_id.isin(docks_in)
            row[f"{name}_{k}"] = (w[m & before][k].sum() / r.minutes_before,
                                  w[m & ~before][k].sum() / r.minutes_during)
    rows.append(row)


def lift(rs, k):
    nb, nd_ = sum(x[f"near_{k}"][0] for x in rs), sum(x[f"near_{k}"][1] for x in rs)
    cb, cd = sum(x[f"ctl_{k}"][0] for x in rs), sum(x[f"ctl_{k}"][1] for x in rs)
    return (nd_ / nb) / (cd / cb), nd_ / nb, cd / cb


rng = np.random.default_rng(1)
lines = [f"Bike lift against docks near other subway platforms ({len(subway_docks)} of {len(docks)} docks "
         f"within {radius:.0f} m of a platform); {len(rows)} episodes"]
for k in ("taken", "returned"):
    l, a, b = lift(rows, k)
    bs = [lift([rows[i] for i in rng.integers(0, len(rows), len(rows))], k)[0] for _ in range(3000)]
    lines.append(f"{k}: near ratio {a:.3f}, control ratio {b:.3f}, lift {l:.3f} "
                 f"(episode bootstrap 95% {np.percentile(bs, 2.5):.3f} to {np.percentile(bs, 97.5):.3f})")
for name, sub in (("matched an unplanned alert", [x for x in rows if x["explained_by"].startswith("unplanned")]),
                  ("not matched", [x for x in rows if not x["explained_by"].startswith("unplanned")])):
    if sub:
        lines.append(f"{name} ({len(sub)}): taken lift {lift(sub, 'taken')[0]:.3f}, "
                     f"returned lift {lift(sub, 'returned')[0]:.3f}")
print("\n".join(lines))
open(f"{out_dir}/bike_effect_subway_control.txt", "w").write("\n".join(lines) + "\n")
