#!/bin/sh
# Build the site's last-24-hours summary and trains from the live jobs' output, then
# write both to Redis (systemd: nyc-live-publish, 10 minutes after each run).
# The builder is personal_site/scripts/build-nyc-live-mock.py, copied to site/ with
# the subway graph it maps trains onto. Lead times (MTA alert vs my detector) accumulate in
# /srv/nyc-live/leads.json, which the clean-up leaves alone.
# The builder keeps what it has read of the jobs' output in tmp/cache (NYC_LIVE_CACHE), so a
# run opens only the files committed since the last one; deleting the folder is always safe.
set -e
cd /srv/nyc-live/site
rm -f /srv/nyc-live/tmp/summary.json /srv/nyc-live/tmp/trains.json
status=0
NYC_LIVE_SINCE_HOURS=26 NYC_LIVE_LEADS=/srv/nyc-live/leads.json NYC_LIVE_CACHE=/srv/nyc-live/tmp/cache /srv/nyc-live/venv/bin/python scripts/build-nyc-live-mock.py /srv/nyc-live \
  /srv/nyc-live/tmp/summary.json /srv/nyc-live/tmp/trains.json || status=$?
# 3: the jobs have no output yet (right after a first start). Nothing to publish.
[ "$status" = 3 ] && exit 0
[ "$status" = 0 ] || exit "$status"
/srv/nyc-live/venv/bin/python /srv/nyc-live/deploy/publish_redis.py \
  nyc-live:24h=/srv/nyc-live/tmp/summary.json nyc-live:trains=/srv/nyc-live/tmp/trains.json
