"""Copy whole days of the Citi Bike recording into a frozen replay input, and prepare it.

John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026

Takes the snapshots from midnight to midnight New York time (EST, UTC-5, in December) for
<days> days starting <date>, copies them to <out dir>/input, and runs
recorder/prepare_replay.py on that copy (file times = snapshot times, manifest with
SHA-256 in <out dir>/MANIFEST.txt). Used for the Saturday model choice and the
Monday-Tuesday holdout (PLAN.md sections 5b and 5c).

Usage (from final-project/):  python experiments/freeze_day.py 2026-12-05 1 out/model/sat
Subway trips (PLAN.md phase 2b): ... 2026-12-04 3 out/subway-model data/subway/trips trips-
"""

import datetime as dt
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "recorder"))
import prepare_replay  # noqa: E402

EST = dt.timedelta(hours=-5)


def main(day, days, out_dir, src="data/status", prefix="status-"):
    start = dt.datetime.strptime(day, "%Y-%m-%d") - EST  # NYC midnight in UTC
    end = start + dt.timedelta(days=int(days))
    lo, hi = start.strftime("%Y%m%dT%H%M%S"), end.strftime("%Y%m%dT%H%M%S")
    k = len(prefix)
    names = sorted(n for n in os.listdir(src)
                   if n.startswith(prefix) and lo <= n[k:k + 15] < hi)
    if not names:
        sys.exit("no snapshots between %sZ and %sZ" % (lo, hi))
    times = [dt.datetime.strptime(n[k:k + 15], "%Y%m%dT%H%M%S") for n in names]
    if end - times[-1] > dt.timedelta(minutes=5):
        sys.exit("recording not complete: last snapshot %sZ, period ends %sZ" % (names[-1][k:k + 15], hi))
    if times[0] - start > dt.timedelta(minutes=5):
        print("WARNING: recording starts late: first snapshot %sZ, period starts %sZ" % (names[0][k:k + 15], lo))
    for a, b in zip(times, times[1:]):
        if b - a > dt.timedelta(minutes=2):
            print("WARNING: gap of %s after %sZ" % (b - a, a.strftime("%Y-%m-%d %H:%M:%S")))
    dst = os.path.join(out_dir, "input")
    if os.path.exists(dst):
        shutil.rmtree(dst)
    os.makedirs(dst)
    for n in names:
        shutil.copy2(os.path.join(src, n), os.path.join(dst, n))
    print("%d snapshots, %s to %s (UTC) -> %s" % (len(names), names[0], names[-1], dst))
    prepare_replay.main(dst)


if __name__ == "__main__":
    if len(sys.argv) not in (4, 6):
        sys.exit(__doc__)
    main(*sys.argv[1:])
