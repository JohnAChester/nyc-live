#!/bin/sh
# Paste the Upstash Redis REST token for the publisher (Vercel keeps it as a sensitive
# variable, so `vercel env pull` can't copy it). Run on the server:
#   sudo /srv/nyc-live/deploy/set-redis-token.sh
# The token isn't echoed, and is written only to /etc/nyc-live/redis.env (root-only).
set -e
[ "$(id -u)" = 0 ] || { echo "Run with sudo." >&2; exit 1; }
printf "Upstash REST token (input hidden): "
stty -echo; read -r T; stty echo; echo
[ ${#T} -ge 30 ] || { echo "That looks too short for an Upstash token; nothing changed." >&2; exit 1; }
F=/etc/nyc-live/redis.env
touch "$F"; chmod 600 "$F"
grep -v '^KV_REST_API_TOKEN=' "$F" > "$F.new" || true
echo "KV_REST_API_TOKEN=$T" >> "$F.new"
mv "$F.new" "$F"; chmod 600 "$F"
echo "Saved. Publishing once to check it:"
systemctl start nyc-live-publish && journalctl -u nyc-live-publish -n 2 --no-pager -o cat
systemctl enable --now nyc-live-publish.timer
echo "Publishing every 5 minutes."
