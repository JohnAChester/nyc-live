#!/bin/sh
# Start one of the two live Spark jobs (systemd: nyc-live-bikes, nyc-live-subway).
# Paths are relative to /srv/nyc-live, laid out like the project folder.
set -e
cd /srv/nyc-live
INFO=$(ls data/station_information/station_information-*.json 2>/dev/null | tail -n 1)
if [ -z "$INFO" ]; then
  echo "No station_information yet: the GBFS recorder saves it on its first fetch." >&2
  exit 1
fi
JAR=/srv/nyc-live/stationalerts.jar

# spark-submit with memory beyond the heap capped too, so each job stays near 1 GB for
# days: the serial GC (no G1 bookkeeping), bounded direct buffers and class metadata,
# bounded RocksDB state store memory, and few glibc malloc arenas (MALLOC_ARENA_MAX in the unit).
submit() {
  exec "$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory "${DRIVER_MEM:-768m}" \
    --conf spark.ui.enabled=false \
    --conf "spark.driver.extraJavaOptions=-XX:+UseSerialGC -XX:MaxDirectMemorySize=256m -XX:MaxMetaspaceSize=256m" \
    --conf spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage=true \
    --conf spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB=192 \
    "$@"
}

case "$1" in
  bikes)
    # low=1: alert at the last bike. The default (2 or fewer) scores F1 0.27 against 0.44 on
    # 12/12-12/17: it fires early, then stays silent when the station does run empty.
    submit --class StationAlerts "$JAR" live data/status "$INFO" out/live low=1 ;;
  subway)
    # Joins the bike job's events, so wait until it has written some.
    if [ ! -d out/live/events/_spark_metadata ]; then
      echo "Waiting for out/live/events from nyc-live-bikes." >&2
      exit 1
    fi
    # schedule-live: the scheduled gap as the hour's average (deploy/make_live_schedule.py).
    # No bikeEvents=/stationInfo=: the stream-stream join (query 4, near_bikes) is for the
    # paper's replays. The site doesn't read it, and live it held the largest checkpoint.
    submit --class SubwayDisruptions "$JAR" live data/subway/trips data/subway/schedule-live out/subway-live ;;
  *)
    echo "Usage: run-job.sh bikes|subway" >&2
    exit 2 ;;
esac
