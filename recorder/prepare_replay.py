"""Prepare a recording for replay, and write its manifest.

John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026

Spark's file stream source takes new files in order of modification time, not name.
Copying a recording (git clone, unzip, hdfs dfs -put) can reset those times, and a replay
would then read snapshots out of order and silently give different results. This script:

  1. sets each snapshot file's modification time to the time in its name
     (status-20261204T194432Z.jsonl.gz -> 2026-12-04 19:44:32 UTC),
  2. checks that modification-time order now equals name order (exit code 1 if not),
  3. writes data/MANIFEST.txt: file count, first/last snapshot, gaps longer than 2 minutes,
     and a SHA-256 checksum per file, so anyone can check they have the same recording.

Works for the Citi Bike snapshots (status-*.jsonl.gz) and the subway ones (trips-*.jsonl.gz).

Usage (from final-project/):  python recorder/prepare_replay.py [status or trips dir]
Python 3.6+, standard library only.
"""

import calendar
import hashlib
import os
import re
import sys
import time

NAME = re.compile(r"^(?:status|trips)-(\d{8}T\d{6})Z\.jsonl\.gz$")


def main(status_dir):
    files = []
    for name in sorted(os.listdir(status_dir)):
        m = NAME.match(name)
        if m:
            t = calendar.timegm(time.strptime(m.group(1), "%Y%m%dT%H%M%S"))
            files.append((name, t))
    if not files:
        sys.exit("No snapshot files in " + status_dir)

    for name, t in files:
        os.utime(os.path.join(status_dir, name), (t, t))

    by_mtime = sorted(files, key=lambda f: (os.path.getmtime(os.path.join(status_dir, f[0])), f[0]))
    if [f[0] for f in by_mtime] != [f[0] for f in files]:
        sys.exit("Modification-time order still differs from name order; replay would be out of order")

    gaps = [(a[0], b[0], b[1] - a[1]) for a, b in zip(files, files[1:]) if b[1] - a[1] > 120]
    lines = [
        "Recording manifest (written by recorder/prepare_replay.py)",
        "Files: %d" % len(files),
        "First snapshot: %s" % files[0][0],
        "Last snapshot:  %s" % files[-1][0],
        "Gaps over 2 minutes: %d" % len(gaps),
    ]
    lines += ["  %s -> %s: %d s" % g for g in gaps]
    lines.append("")
    lines.append("SHA-256  file")
    for name, _ in files:
        with open(os.path.join(status_dir, name), "rb") as f:
            lines.append("%s  %s" % (hashlib.sha256(f.read()).hexdigest(), name))

    manifest = os.path.join(status_dir, "..", "MANIFEST.txt")
    with open(manifest, "w") as f:
        f.write("\n".join(lines) + "\n")
    print("%d snapshot files in name order, %d gaps over 2 min; manifest: %s"
          % (len(files), len(gaps), os.path.normpath(manifest)))


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    main(sys.argv[1] if len(sys.argv) > 1 else os.path.join(here, "..", "data", "status"))
