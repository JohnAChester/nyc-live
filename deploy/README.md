# Live on the server

The personal site's hero map (johnchester.dev) replays the last 24 hours from these jobs. They run on
the Lightsail server that also hosts the Lumbr search demo (`large_3_0`: 8 GB RAM, 2 vCPU, Ubuntu 24.04,
static IP 52.86.172.3).

```
GBFS + MTA feeds --> recorders --> StationAlerts + SubwayDisruptions (live) --> Parquet in out/
   every 60 s / 30 s                 Spark 4.3.0, local[2]                       |
                                                                                 v
site's hero <-- /api/nyc-live, /api/nyc-live/trains (Vercel) <-- Upstash Redis <-- publisher, 10 min after each run
```

| Service (systemd) | What it does |
|---|---|
| `nyc-live-record-gbfs`, `nyc-live-record-subway` | `recorder/record_*.py`, writing to `/srv/nyc-live/data` |
| `nyc-live-bikes` | StationAlerts live: `out/live` |
| `nyc-live-subway` | SubwayDisruptions live: `out/subway-live` (waits for `out/live/events`) |
| `nyc-live-publish.timer` | 10 min after each run finishes: the site's `build-nyc-live-mock.py` over the last 26 hours, then `publish_redis.py` writes `nyc-live:24h` and `nyc-live:trains` (gzip + base64, 1-hour expiry) |
| `nyc-live-clean.timer` | hourly: recordings older than 2 days, job output older than 3 days, recorder logs trimmed |

The server keeps only 2 days of recordings; the full history lives on the laptop. `deploy/pull_recordings.py`, run nightly at 3:30 am by the Windows scheduled task "nyc-live pull recordings" (or as soon as the laptop is on after a missed run), copies every finished file it does not have into `data/server/` and appends a line to `data/server/pull.log`. A run must happen within 2 days of a file's recording, or that file is lost.

## Sharing the server with Lumbr

Everything runs in `nyc-live.slice`: MemoryHigh 2.5 GB, MemoryMax 3 GB, CPU and I/O weight 20 (Lumbr has
the default 100). Each Spark job has a 768 MB heap plus caps beyond it (serial GC, 256 MB direct and
metaspace, RocksDB bounded to 192 MB, `MALLOC_ARENA_MAX=2`): about 0.7-0.9 GB each, 1.9 GB for the slice.
Measured with both jobs running: Lumbr's 150 sequential k=1 searches, median 0.26 s, max 0.37 s.

## Install or update

From the project folder, make a bundle with the jar, `recorder/`, `deploy/`,
`data/subway/schedule/`, `data/subway/static/gtfs/stops.txt`, and from personal_site
`scripts/build-nyc-live-mock.py` and `src/data/subway-graph.json` under `site/` (same paths). Then:

```bash
scp nyc-live-bundle.tgz ubuntu@52.86.172.3:/tmp/
ssh ubuntu@52.86.172.3 'mkdir -p /tmp/b && tar -xzf /tmp/nyc-live-bundle.tgz -C /tmp/b && cd /tmp/b && sudo sh deploy/setup.sh'
```

`setup.sh` installs Spark once (checksum checked), the publisher's Python (pandas, pyarrow), the code and
the units, and restarts the jobs; they resume from their checkpoints in `out/`.

The live subway job reads `data/subway/schedule-live`, which `setup.sh` derives from `data/subway/schedule`
with `make_live_schedule.py`: the scheduled gap is the hour's average (60 / trains) rather than its
median. Where two services share a platform and arrive in pairs, the median is the short gap inside a
pair (the A at Euclid Av overnight: 2.5 min, though a train comes every 10 min on average), so ordinary
waits were flagged. The paper's experiments keep the median table.

Redis: `/etc/nyc-live/redis.env` (root-only) holds `KV_REST_API_URL` and `KV_REST_API_TOKEN`. Vercel
keeps the token as a sensitive variable, so it can't be pulled; paste it from the Upstash console with
`ssh -t ubuntu@52.86.172.3 sudo /srv/nyc-live/deploy/set-redis-token.sh`.

## Check on it

```bash
systemctl list-units 'nyc-live*'
journalctl -u nyc-live-subway -n 20         # [passages] batch ... lines
journalctl -u nyc-live-publish -n 5         # "nyc-live:24h: ... stored"
systemctl show nyc-live.slice -p MemoryCurrent
```

Stopping a job mid-batch logs `Job ... cancelled because SparkContext was shut down`; that's expected, and
the next start picks up from the checkpoint. If the publisher stops, the Redis keys expire within an hour
and the site falls back to its typical-day map.

## MTA terms

mta.info developer terms (updated Mar 13, 2024): hosting the feed data on our own server is allowed; the
site must not claim the data is accurate or timely, and says it may not be real time; no MTA logos, route
symbols or implied endorsement. Whether a free site needs an MTA license isn't stated (MTALicensing@nyct.com).
