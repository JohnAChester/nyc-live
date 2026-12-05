"""Record the live MTA subway feeds for phase 2 (subway disruptions).

John Chester | CISC 5950 Big Data Computing | 12/4/2026

Every 30 s this fetches the 8 GTFS-realtime subway feeds (protobuf), decodes the
trip updates and vehicle positions, and writes one gzipped JSON-lines file per
fetch, one row per train:

    data/subway/trips/trips-20261204T230000Z.jsonl.gz

Row fields:
    feed, feed_ts       which feed, and its header timestamp (event time)
    fetched_at          when we fetched it
    trip_id, start_date, route_id, train_id, assigned
    direction           N or S (from the stop IDs)
    stops               the next MAX_STOPS stops: [[stop_id, arrival, departure], ...]
                        (epoch seconds; null where the feed gives none)
    veh_stop, veh_status, veh_ts
                        from the vehicle position, when there is one
                        (status 0 incoming, 1 stopped at, 2 in transit to)

Every 60 s it also fetches the MTA subway service alerts (JSON) and, when they
changed, writes a compact copy (one row per alert) to
    data/subway/alerts/alerts-20261204T230000Z.jsonl.gz

Files are written under a name starting with "." and renamed when complete, as
in record_gbfs.py. The protobuf decoder is a small standard-library one that
reads only the GTFS-realtime fields above (wire format: field number + type).

Python 3.6+, standard library only.

Usage (from final-project/):
    python recorder/record_subway.py            # record until stopped
    python recorder/record_subway.py --once     # one fetch, for testing
Stop: create the file data/STOP_SUBWAY (or Ctrl+C). Log: data/subway_recorder.log
"""

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

BASE = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"
FEEDS = {
    "1234567S": "nyct%2Fgtfs",
    "ACE": "nyct%2Fgtfs-ace",
    "BDFM": "nyct%2Fgtfs-bdfm",
    "G": "nyct%2Fgtfs-g",
    "JZ": "nyct%2Fgtfs-jz",
    "NQRW": "nyct%2Fgtfs-nqrw",
    "L": "nyct%2Fgtfs-l",
    "SIR": "nyct%2Fgtfs-si",
}
ALERTS = "camsys%2Fsubway-alerts.json"
INTERVAL = 30          # seconds between trip fetches (the feeds refresh about every 30 s)
ALERT_EVERY = 2        # fetch alerts every 2nd loop (60 s)
MAX_STOPS = 8          # next stops kept per train
HEADERS = {"User-Agent": "subway-recorder (student project)"}

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "..", "data")
TRIPS_DIR = os.path.join(DATA, "subway", "trips")
ALERTS_DIR = os.path.join(DATA, "subway", "alerts")
LOG = os.path.join(DATA, "subway_recorder.log")
STOP = os.path.join(DATA, "STOP_SUBWAY")


def log(msg):
    line = f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ} {msg}"
    print(line, flush=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def fetch(path):
    req = urllib.request.Request(BASE + path, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=30) as res:
        return res.read()


def write_atomic(path, data):
    folder, name = os.path.split(path)
    tmp = os.path.join(folder, "." + name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


# ---------------------------------------------------------------- protobuf --

def varint(buf, i):
    shift = result = 0
    while True:
        b = buf[i]
        i += 1
        result |= (b & 0x7F) << shift
        if b < 0x80:
            return result, i
        shift += 7


def fields(buf):
    """Yield (field number, value) for one message. Length-delimited values are
    bytes (sub-messages or strings); varints are ints; fixed types are skipped."""
    i, n = 0, len(buf)
    while i < n:
        key, i = varint(buf, i)
        num, wt = key >> 3, key & 7
        if wt == 0:
            v, i = varint(buf, i)
            yield num, v
        elif wt == 2:
            ln, i = varint(buf, i)
            yield num, buf[i:i + ln]
            i += ln
        elif wt == 1:
            i += 8
        elif wt == 5:
            i += 4
        else:
            raise ValueError(f"unsupported wire type {wt}")


def signed64(v):
    return v - (1 << 64) if v >= 1 << 63 else v


def trip_descriptor(buf):
    t = {}
    for num, v in fields(buf):
        if num == 1:
            t["trip_id"] = v.decode()
        elif num == 3:
            t["start_date"] = v.decode()
        elif num == 5:
            t["route_id"] = v.decode()
        elif num == 1001:  # NYCT extension
            for n2, v2 in fields(v):
                if n2 == 1:
                    t["train_id"] = v2.decode()
                elif n2 == 2:
                    t["assigned"] = bool(v2)
    return t


def event_time(buf):
    for num, v in fields(buf):
        if num == 2:
            return signed64(v)
    return None


def stop_time_update(buf):
    stop, arr, dep = None, None, None
    for num, v in fields(buf):
        if num == 4:
            stop = v.decode()
        elif num == 2:
            arr = event_time(v)
        elif num == 3:
            dep = event_time(v)
    return [stop, arr, dep]


def decode_feed(buf):
    """Returns (header timestamp, {trip key: row})."""
    ts, trips = None, {}
    for num, v in fields(buf):
        if num == 1:
            for n2, v2 in fields(v):
                if n2 == 3:
                    ts = v2
        elif num == 2:
            for n2, v2 in fields(v):
                if n2 == 3:  # trip_update
                    trip, stops = {}, []
                    for n3, v3 in fields(v2):
                        if n3 == 1:
                            trip = trip_descriptor(v3)
                        elif n3 == 2:
                            stops.append(stop_time_update(v3))
                    row = trips.setdefault(key(trip), {})
                    row.update(trip)
                    row["stops"] = stops
                elif n2 == 4:  # vehicle position
                    trip, veh = {}, {}
                    for n3, v3 in fields(v2):
                        if n3 == 1:
                            trip = trip_descriptor(v3)
                        elif n3 == 4:
                            veh["veh_status"] = v3
                        elif n3 == 5:
                            veh["veh_ts"] = v3
                        elif n3 == 7:
                            veh["veh_stop"] = v3.decode()
                    row = trips.setdefault(key(trip), {})
                    row.update(trip)
                    row.update(veh)
    return ts, trips


def key(trip):
    return (trip.get("start_date"), trip.get("trip_id"))


# -------------------------------------------------------------- recording --

def record_trips(prev_ts):
    fetched_at = int(time.time())
    rows, counts, errors = [], {}, []
    for feed, path in FEEDS.items():
        try:
            ts, trips = decode_feed(fetch(path))
        except Exception as e:
            errors.append(f"{feed}: {type(e).__name__}: {e}")
            continue
        if ts is not None and prev_ts.get(feed) == ts:
            counts[feed] = "same"
            continue
        prev_ts[feed] = ts
        n = 0
        for t in trips.values():
            stops = t.get("stops") or []
            if not t.get("trip_id") or not (stops or t.get("veh_stop")):
                continue
            first = stops[0][0] if stops else t.get("veh_stop")
            row = {
                "feed": feed,
                "feed_ts": ts,
                "fetched_at": fetched_at,
                "trip_id": t.get("trip_id"),
                "start_date": t.get("start_date"),
                "route_id": t.get("route_id"),
                "train_id": t.get("train_id"),
                "assigned": t.get("assigned"),
                "direction": first[-1] if first and first[-1] in "NS" else None,
                "stops": stops[:MAX_STOPS],
                "veh_stop": t.get("veh_stop"),
                "veh_status": t.get("veh_status"),
                "veh_ts": t.get("veh_ts"),
            }
            rows.append(json.dumps(row, separators=(",", ":")))
            n += 1
        counts[feed] = n
    for e in errors:
        log(f"ERROR {e}")
    if rows:
        stamp = datetime.fromtimestamp(fetched_at, timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = os.path.join(TRIPS_DIR, f"trips-{stamp}.jsonl.gz")
        write_atomic(path, gzip.compress(("\n".join(rows) + "\n").encode("utf-8")))
        log(f"wrote {os.path.basename(path)}: {len(rows)} trains {counts}")
    else:
        log(f"no new trip data {counts}")


def english(texts):
    for t in (texts or {}).get("translation", []):
        if t.get("language") == "en":
            return t.get("text")
    return None


def record_alerts(prev_hash):
    fetched_at = int(time.time())
    raw = fetch(ALERTS)
    doc = json.loads(raw.decode("utf-8"))
    rows = []
    for e in doc.get("entity", []):
        a = e.get("alert", {})
        m = a.get("transit_realtime.mercury_alert", {})
        rows.append({
            "alert_id": e.get("id"),
            "alert_type": m.get("alert_type"),
            "created_at": m.get("created_at"),
            "updated_at": m.get("updated_at"),
            "active_period": [[p.get("start"), p.get("end")] for p in a.get("active_period", [])],
            "routes": sorted({ie["route_id"] for ie in a.get("informed_entity", []) if ie.get("route_id")}),
            "stops": sorted({ie["stop_id"] for ie in a.get("informed_entity", []) if ie.get("stop_id")}),
            "header": english(a.get("header_text")),
        })
    body = "\n".join(json.dumps(r, separators=(",", ":"), sort_keys=True) for r in rows)
    h = hashlib.sha256(body.encode("utf-8")).hexdigest()
    if h == prev_hash:
        return h
    feed_ts = doc.get("header", {}).get("timestamp")
    lines = [json.dumps(dict(r, feed_ts=feed_ts, fetched_at=fetched_at), separators=(",", ":"))
             for r in rows]
    stamp = datetime.fromtimestamp(fetched_at, timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = os.path.join(ALERTS_DIR, f"alerts-{stamp}.jsonl.gz")
    write_atomic(path, gzip.compress(("\n".join(lines) + "\n").encode("utf-8")))
    log(f"wrote {os.path.basename(path)}: {len(rows)} alerts")
    return h


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="fetch once and exit")
    args = parser.parse_args()

    os.makedirs(TRIPS_DIR, exist_ok=True)
    os.makedirs(ALERTS_DIR, exist_ok=True)
    log(f"subway recorder started (pid {os.getpid()})")

    prev_ts, alert_hash, loop = {}, None, 0
    while True:
        if os.path.exists(STOP):
            log("STOP_SUBWAY file found; exiting")
            return
        start = time.time()
        try:
            record_trips(prev_ts)
        except Exception as e:
            log(f"ERROR trips {type(e).__name__}: {e}")
        if loop % ALERT_EVERY == 0:
            try:
                alert_hash = record_alerts(alert_hash)
            except Exception as e:
                log(f"ERROR alerts {type(e).__name__}: {e}")
        loop += 1
        if args.once:
            return
        time.sleep(max(1.0, INTERVAL - (time.time() - start)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("stopped by Ctrl+C")
        sys.exit(0)
