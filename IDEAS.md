# Spark Practical Project: Ideas

Tool: **Spark Structured Streaming** (Scala). Rule: streaming must be a real need, meaning the answer is only useful while it's happening.

Reproducibility plan for any live feed: record every raw event to files while processing live, publish the recording, and report results from a replay of that recording.

## Shortlist

### Wikipedia live edits (Wikimedia EventStreams)
- Feed: `https://stream.wikimedia.org/v2/stream/recentchange` (server-sent events, JSON, no auth, dozens of events/sec)
- Question: which pages are suddenly edited by many distinct people? (breaking news, edit wars, vandalism)
- Spark: sliding event-time windows, distinct editors per page, watermarks for late events

### Citi Bike station status (GBFS)
- Feed: Citi Bike GBFS `station_status.json` + `station_information.json` (JSON, no auth, refreshed about every minute)
- Question: which stations are about to run empty or full, so rebalancing trucks can be sent there?
- Spark: per-station state over time, rate of change in bikes/docks, alerts before a station hits 0
- Bonus: ties in with the website hero

## Other candidates
- **NYC subway delays (MTA GTFS-realtime):** detect delays spreading along a line as they form. Pairs with Citi Bike: does a subway outage cause a bike-demand spike at nearby stations? (protobuf format)
- **Phishing-domain detection (Certificate Transparency logs):** new TLS certificates in real time; flag look-alike domains (e.g. `paypa1-login-secure.com`) before the phishing site goes live
- **Ship tracking (AIS via aisstream.io, free key):** port congestion, ships loitering or going dark
- **Live aircraft positions (OpenSky Network):** holding patterns and go-arounds near NYC airports (rate-limited without an account)
- **Bluesky live feed (Jetstream):** trending hashtags/topics right now, sudden bursts
- **Live crypto trades (Coinbase public feed):** rolling volatility, sudden price-jump and large-trade alerts
