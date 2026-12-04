"""Record the live Citi Bike GBFS station feed for the Spark Streaming project.

John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026

Every 60 s (the feed's ttl) this fetches station_status.json and writes the
fields the Spark job uses as one gzipped JSON-lines file per fetch:

    data/status/status-20261204T171500Z.jsonl.gz

Each file is written under a name starting with "." and renamed when complete;
Spark's file source skips names starting with "." or "_", so it never reads a
half-written file. A fetch whose feed last_updated matches the previous one is
not written again (nothing new). station_information.json (names, locations,
capacity) is saved once per UTC day to data/station_information/.

Python 3.6+, standard library only.

Usage (from final-project/):
    python recorder/record_gbfs.py              # record until stopped
    python recorder/record_gbfs.py --once       # one fetch, for testing
Stop: create the file data/STOP (or Ctrl+C). Log: data/recorder.log
"""

import argparse
import gzip
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

FEED = "https://gbfs.lyft.com/gbfs/2.3/bkn/en"
FIELDS = (
    "station_id",
    "num_bikes_available",
    "num_ebikes_available",
    "num_docks_available",
    "num_bikes_disabled",
    "num_docks_disabled",
    "is_installed",
    "is_renting",
    "is_returning",
    "last_reported",
)
INTERVAL = 60  # seconds; the feed's ttl
HEADERS = {"User-Agent": "gbfs-recorder (student project)"}

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "..", "data")
STATUS_DIR = os.path.join(DATA, "status")
INFO_DIR = os.path.join(DATA, "station_information")
LOG = os.path.join(DATA, "recorder.log")
STOP = os.path.join(DATA, "STOP")


def log(msg):
    line = f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ} {msg}"
    print(line, flush=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def fetch(name):
    req = urllib.request.Request(f"{FEED}/{name}.json", headers=HEADERS)
    with urllib.request.urlopen(req, timeout=30) as res:
        return json.load(res)


def write_atomic(path, data: bytes):
    folder, name = os.path.split(path)
    tmp = os.path.join(folder, "." + name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def save_station_information(day):
    path = os.path.join(INFO_DIR, f"station_information-{day}.json")
    if os.path.exists(path):
        return
    info = fetch("station_information")
    write_atomic(path, json.dumps(info).encode("utf-8"))
    log(f"saved station_information for {day}: {len(info['data']['stations'])} stations")


def record_once(prev_updated):
    """Fetch and write one snapshot. Returns the feed's last_updated."""
    fetched_at = int(time.time())
    status = fetch("station_status")
    updated = status["last_updated"]
    if updated == prev_updated:
        log(f"feed unchanged (last_updated {updated}); not written")
        return updated

    rows = []
    for s in status["data"]["stations"]:
        row = {k: s.get(k) for k in FIELDS}
        row["feed_last_updated"] = updated
        row["fetched_at"] = fetched_at
        rows.append(json.dumps(row, separators=(",", ":")))

    stamp = datetime.fromtimestamp(fetched_at, timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = os.path.join(STATUS_DIR, f"status-{stamp}.jsonl.gz")
    write_atomic(path, gzip.compress(("\n".join(rows) + "\n").encode("utf-8")))
    log(f"wrote {os.path.basename(path)}: {len(rows)} stations, feed age {fetched_at - updated}s")
    return updated


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="fetch once and exit")
    args = parser.parse_args()

    os.makedirs(STATUS_DIR, exist_ok=True)
    os.makedirs(INFO_DIR, exist_ok=True)
    log(f"recorder started (pid {os.getpid()})")

    prev = None
    while True:
        if os.path.exists(STOP):
            log("STOP file found; exiting")
            return
        start = time.time()
        try:
            save_station_information(datetime.now(timezone.utc).strftime("%Y-%m-%d"))
            prev = record_once(prev)
        except Exception as e:  # network blips: log and try again next minute
            log(f"ERROR {type(e).__name__}: {e}")
        if args.once:
            return
        time.sleep(max(1.0, INTERVAL - (time.time() - start)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("stopped by Ctrl+C")
        sys.exit(0)
