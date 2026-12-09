"""Copy a span of a recording (New York local times) into a replay input, and prepare it.

Like freeze_day.py, but the span may end before the recording does (to score part of today).
Usage (from final-project/):
  python experiments/freeze_span.py 2026-12-09T00:00 2026-12-09T16:00 out/today/bikes data/server/status status-
"""
import datetime as dt
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "recorder"))
import prepare_replay  # noqa: E402

EST = dt.timedelta(hours=-5)  # December


def main(start, end, out_dir, src, prefix):
    lo_t = dt.datetime.strptime(start, "%Y-%m-%dT%H:%M") - EST
    hi_t = dt.datetime.strptime(end, "%Y-%m-%dT%H:%M") - EST
    lo, hi = lo_t.strftime("%Y%m%dT%H%M%S"), hi_t.strftime("%Y%m%dT%H%M%S")
    k = len(prefix)
    names = sorted(n for n in os.listdir(src) if n.startswith(prefix) and lo <= n[k:k + 15] < hi)
    if not names:
        sys.exit("no files between %sZ and %sZ" % (lo, hi))
    times = [dt.datetime.strptime(n[k:k + 15], "%Y%m%dT%H%M%S") for n in names]
    if hi_t - times[-1] > dt.timedelta(minutes=5):
        sys.exit("recording not complete: last file %sZ, span ends %sZ" % (names[-1][k:k + 15], hi))
    for a, b in zip(times, times[1:]):
        if b - a > dt.timedelta(minutes=2):
            print("WARNING: gap of %s after %sZ" % (b - a, a.strftime("%Y-%m-%d %H:%M:%S")))
    dst = os.path.join(out_dir, "input")
    if os.path.exists(dst):
        shutil.rmtree(dst)
    os.makedirs(dst)
    for n in names:
        shutil.copy2(os.path.join(src, n), os.path.join(dst, n))
    print("%d files, %s to %s (UTC) -> %s" % (len(names), names[0], names[-1], dst))
    prepare_replay.main(dst)


if __name__ == "__main__":
    if len(sys.argv) != 6:
        sys.exit(__doc__)
    main(*sys.argv[1:])
