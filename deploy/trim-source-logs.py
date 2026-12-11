#!/usr/bin/env python3
"""Trim the file-source logs in the live jobs' checkpoints (systemd: nyc-live-trim, daily).

Each streaming file source logs every file it has read, and Spark 4.3 never drops an entry:
the sink side has a `retention` option, the source side has none. The logs grew by about
11,000 entries a day per source, and Spark rewrites the whole log every 10 batches.

An entry is only needed while its file can still be listed. The jobs' outputs keep 30 hours
in their sink logs and clean.sh deletes recordings after 2 days, so an entry older than
KEEP_HOURS (60) names a file no source will see again. Run with the jobs stopped: a running
job keeps its latest compact file in memory and would write the old entries back.
"""
import glob
import json
import os
import sys
import time

KEEP_HOURS = float(os.environ.get("KEEP_HOURS", "60"))
root = sys.argv[1] if len(sys.argv) > 1 else "/srv/nyc-live/out"
cutoff_ms = (time.time() - KEEP_HOURS * 3600) * 1000

for d in sorted(glob.glob(f"{root}/*/checkpoint/*/sources/*")):
    compacts = [f for f in os.listdir(d) if f.endswith(".compact")]
    if not compacts:
        continue
    # Spark reads the latest compact file and the batches after it
    latest = max(compacts, key=lambda f: int(f.split(".")[0]))
    path = os.path.join(d, latest)
    with open(path, encoding="utf-8") as f:
        header, *entries = f.read().split("\n")
    entries = [e for e in entries if e]
    keep = [e for e in entries if json.loads(e)["timestamp"] >= cutoff_ms]
    print(f"{d}/{latest}: {len(entries)} -> {len(keep)} entries")
    if len(keep) == len(entries):
        continue
    st = os.stat(path)
    tmp = path + ".trim"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join([header] + keep))  # Spark writes no final newline
    if hasattr(os, "chown"):  # not on Windows, where it is only tested
        os.chown(tmp, st.st_uid, st.st_gid)
    os.chmod(tmp, st.st_mode)
    os.replace(tmp, path)
    # Hadoop's local file system checks a file against its .crc when there is one
    crc = os.path.join(d, f".{latest}.crc")
    if os.path.exists(crc):
        os.remove(crc)
