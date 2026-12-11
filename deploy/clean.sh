#!/bin/sh
# Keep the disk to what the site needs (systemd: nyc-live-clean, hourly).
# Recordings: 2 days (the jobs read each file within minutes). Job output: 3 days
# (the publisher reads the last 26 hours). Spark's checkpoints are left alone:
# Spark prunes its own state.
cd /srv/nyc-live
find data/status data/subway/trips data/subway/alerts -name '*.jsonl.gz' -mmin +2880 -delete
find out -path '*/checkpoint' -prune -o -type f -name 'part-*' -mmin +4320 -print | xargs -r rm -f
# Recorder logs: keep the last 5,000 lines.
for f in data/recorder.log data/subway_recorder.log; do
  if [ -f "$f" ] && [ "$(wc -l < "$f")" -gt 20000 ]; then
    # Rewrite in place: the recorder keeps the file open, so it must stay the same file.
    tail -n 5000 "$f" > "$f.tmp" && cat "$f.tmp" > "$f" && rm -f "$f.tmp"
  fi
done
# The jobs' progress logs (one JSON line per batch): keep the last 5,000 lines. The
# listener opens the file for each line, so replacing it is safe.
for f in out/live/progress.jsonl out/subway-live/progress.jsonl; do
  if [ -f "$f" ] && [ "$(wc -l < "$f")" -gt 20000 ]; then
    tail -n 5000 "$f" > "$f.tmp" && mv "$f.tmp" "$f"
  fi
done
df -h / | tail -n 1
