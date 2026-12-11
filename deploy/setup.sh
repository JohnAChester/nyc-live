#!/bin/sh
# Install or update nyc-live on the Lightsail server it shares with Lumbr (Ubuntu 24.04).
# Run as ubuntu from the unpacked bundle (see README.md in this folder):
#   sudo sh deploy/setup.sh
# Safe to run again: it updates the code and units and restarts the services.
set -e
B=$(cd "$(dirname "$0")/.." && pwd)
SPARK=spark-4.3.0-bin-hadoop3

# 1. A system user and the folders, laid out like the project folder.
id nyclive >/dev/null 2>&1 || useradd --system --home-dir /srv/nyc-live --shell /usr/sbin/nologin nyclive
install -d -o nyclive -g nyclive /srv/nyc-live /srv/nyc-live/data /srv/nyc-live/data/subway /srv/nyc-live/out /srv/nyc-live/tmp
install -d -m 700 /etc/nyc-live

# 2. Spark, once (official Apache build, checked against its published SHA-512).
if [ ! -x /opt/spark/bin/spark-submit ]; then
  cd /tmp
  curl -fsSLO "https://dlcdn.apache.org/spark/spark-4.3.0/$SPARK.tgz" \
    || curl -fsSLO "https://archive.apache.org/dist/spark/spark-4.3.0/$SPARK.tgz"
  curl -fsSL "https://downloads.apache.org/spark/spark-4.3.0/$SPARK.tgz.sha512" -o "$SPARK.tgz.sha512" \
    || curl -fsSL "https://archive.apache.org/dist/spark/spark-4.3.0/$SPARK.tgz.sha512" -o "$SPARK.tgz.sha512"
  want=$(tr -d ' \n' < "$SPARK.tgz.sha512" | sed 's/.*://' | tr 'A-F' 'a-f')
  got=$(sha512sum "$SPARK.tgz" | cut -d' ' -f1)
  case "$want" in *"$got"*) ;; *) echo "Spark checksum mismatch" >&2; exit 1 ;; esac
  tar -xzf "$SPARK.tgz" -C /opt
  ln -sfn "/opt/$SPARK" /opt/spark
  rm -f "$SPARK.tgz" "$SPARK.tgz.sha512"
  cd "$B"
fi
# Spark logs warnings only (journald gets the jobs' own progress lines).
sed 's/^rootLogger.level = .*/rootLogger.level = warn/' /opt/spark/conf/log4j2.properties.template > /opt/spark/conf/log4j2.properties

# 3. Python for the publisher (the recorders need only the standard library).
if [ ! -x /srv/nyc-live/venv/bin/python ]; then
  apt-get install -y -q python3-venv >/dev/null
  python3 -m venv /srv/nyc-live/venv
  /srv/nyc-live/venv/bin/pip install -q pandas pyarrow
fi

# 4. Code and static inputs from the bundle.
install -o nyclive -g nyclive -m 644 "$B/stationalerts.jar" /srv/nyc-live/stationalerts.jar
rm -rf /srv/nyc-live/recorder /srv/nyc-live/deploy /srv/nyc-live/site /srv/nyc-live/data/subway/schedule /srv/nyc-live/data/subway/static
cp -r "$B/recorder" "$B/deploy" "$B/site" /srv/nyc-live/
cp -r "$B/data/subway/schedule" "$B/data/subway/static" /srv/nyc-live/data/subway/
# The live job's timetable: the scheduled gap as the hour's average (see the script).
/srv/nyc-live/venv/bin/python "$B/deploy/make_live_schedule.py" \
  /srv/nyc-live/data/subway/schedule /srv/nyc-live/data/subway/schedule-live
chown -R nyclive:nyclive /srv/nyc-live
chmod +x /srv/nyc-live/deploy/*.sh
# Run with sudo, so only root may change it.
chown root:root /srv/nyc-live/deploy/set-redis-token.sh

# 5. Services.
cp /srv/nyc-live/deploy/systemd/* /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now nyc-live-record-gbfs nyc-live-record-subway nyc-live-clean.timer nyc-live-trim.timer
systemctl enable nyc-live-bikes nyc-live-subway
systemctl restart nyc-live-record-gbfs nyc-live-record-subway nyc-live-bikes nyc-live-subway
if [ -f /etc/nyc-live/redis.env ]; then
  systemctl enable --now nyc-live-publish.timer
else
  echo "Not publishing yet: put UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN in /etc/nyc-live/redis.env (root-only), then:"
  echo "  sudo systemctl enable --now nyc-live-publish.timer"
fi
systemctl --no-pager --plain list-units 'nyc-live*'
