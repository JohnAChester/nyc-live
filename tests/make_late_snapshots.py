"""Make two "late" snapshot files for the late-data test.

John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026

Takes the newest snapshot in <input dir> and writes two copies into <output dir>, named
as if they arrived 1 and 2 minutes after it, but whose snapshot time (feed_last_updated)
is in the past, with every station's bike count set to 0 so any effect would show:

  late-20min   feed time 20 min before the newest snapshot: behind the 10-minute watermark,
               so Spark's de-duplication step should drop every row as late
  late-5min    feed time 5 min before: inside the watermark, so the rows get through, but
               the per-station state ignores readings older than what it has already seen

Either way the events output should be identical to a replay without these files.

Usage: python tests/make_late_snapshots.py <input dir> <output dir>
"""

import gzip
import json
import os
import sys
import time
import calendar


def main(src, dst):
    files = sorted(f for f in os.listdir(src) if f.startswith("status-") and f.endswith(".jsonl.gz"))
    newest = files[-1]
    with gzip.open(os.path.join(src, newest), "rt") as f:
        rows = [json.loads(line) for line in f]
    t = calendar.timegm(time.strptime(newest[7:22], "%Y%m%dT%H%M%S"))

    for minutes_after, minutes_behind in ((1, 20), (2, 5)):
        out = []
        for r in rows:
            r = dict(r)
            r["feed_last_updated"] -= minutes_behind * 60
            r["fetched_at"] += minutes_after * 60
            r["num_bikes_available"] = 0
            r["num_ebikes_available"] = 0
            out.append(json.dumps(r, separators=(",", ":")))
        name = "status-%sZ.jsonl.gz" % time.strftime("%Y%m%dT%H%M%S", time.gmtime(t + minutes_after * 60))
        with open(os.path.join(dst, name), "wb") as f:
            f.write(gzip.compress(("\n".join(out) + "\n").encode("utf-8")))
        print("%s: feed time %d min behind the newest snapshot (%s)" % (name, minutes_behind, newest))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
