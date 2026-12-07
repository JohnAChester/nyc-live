"""Write JSON files to Upstash Redis for the personal site (nyc-live-publish).

    python publish_redis.py key=file.json [key=file.json ...]

Each value is stored as "gz:" + base64(gzip(json)): the trains file is over 1 MB
as JSON and about a fifth of that compressed. The site's /api/nyc-live routes
decode it. Keys expire after 7 days: if publishing stops, the site keeps showing
the latest complete 24 hours (labelled by its end time), and only falls back to
its typical-day map once the keys are gone. Needs UPSTASH_REDIS_REST_URL
and UPSTASH_REDIS_REST_TOKEN (or the KV_REST_API_* names Vercel uses).
Standard library only.
"""
import base64
import gzip
import json
import os
import sys
import urllib.request

TTL_S = 7 * 24 * 3600


def main(pairs):
    url = os.environ.get("UPSTASH_REDIS_REST_URL") or os.environ["KV_REST_API_URL"]
    token = os.environ.get("UPSTASH_REDIS_REST_TOKEN") or os.environ["KV_REST_API_TOKEN"]
    for pair in pairs:
        key, path = pair.split("=", 1)
        with open(path, "rb") as fh:
            raw = fh.read()
        json.loads(raw)  # never publish a half-written or broken file
        value = "gz:" + base64.b64encode(gzip.compress(raw, 9)).decode("ascii")
        body = json.dumps(["SET", key, value, "EX", str(TTL_S)]).encode()
        req = urllib.request.Request(url, data=body, method="POST",
                                     headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            result = json.load(resp)
        if result.get("result") != "OK":
            raise SystemExit(f"{key}: {result}")
        print(f"{key}: {len(raw):,} bytes of JSON, {len(value):,} stored")


if __name__ == "__main__":
    main(sys.argv[1:])
