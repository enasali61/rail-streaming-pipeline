import gzip
import json
import os
import time
import urllib.request
from datetime import datetime, timezone

BASE = "https://rata.digitraffic.fi/api/v1"
LOG_FILE = "logs/trains.log"
POLL_SECONDS = 2          # how often to read train positions
META_REFRESH_SECONDS = 120  # how often to refresh type/category/delay

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Digitraffic-User": "student-bigdata-project",   # Digitraffic asks clients to identify themselves
    "Accept-Encoding": "gzip",
}

os.makedirs("logs", exist_ok=True)


def get_json(url):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=20) as r:
        raw = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw.decode("utf-8"))


def load_meta(dates, meta):
    """Fill meta[(trainNumber, date)] = type, category, line, operator, latest delay."""
    for d in dates:
        for t in get_json(f"{BASE}/trains/{d}"):
            delay = None
            for row in t.get("timeTableRows", []):
                if row.get("actualTime") is not None:       # last stop that already happened
                    delay = row.get("differenceInMinutes")
            meta[(t["trainNumber"], d)] = {
                "train_type": t.get("trainType") or "UNKNOWN",
                "category": t.get("trainCategory") or "UNKNOWN",
                "line": t.get("commuterLineID") or "",
                "operator": t.get("operatorShortCode") or "UNKNOWN",
                "delay_min": delay,
            }


def to_ms(iso_ts):
    return int(datetime.fromisoformat(iso_ts.replace("Z", "+00:00")).timestamp() * 1000)


print("Starting Live Rail Network Monitor (Finland)...")
meta, last_meta, last_seen = {}, 0, {}

while True:
    try:
        locations = get_json(f"{BASE}/train-locations/latest/")

        dates = {l["departureDate"] for l in locations}
        missing = any((l["trainNumber"], l["departureDate"]) not in meta for l in locations)
        if time.time() - last_meta > META_REFRESH_SECONDS or (missing and not meta):
            try:
                load_meta(dates, meta)
                last_meta = time.time()
            except Exception as e:
                print(f"Meta refresh failed (keeping old data): {e}")

        lines = []
        for l in locations:
            key = (l["trainNumber"], l["departureDate"])
            if last_seen.get(key) == l["timestamp"]:       # same position as last poll
                continue
            last_seen[key] = l["timestamp"]

            m = meta.get(key, {})
            lon, lat = l["location"]["coordinates"]
            record = {
                "train_number": l["trainNumber"],
                "departure_date": l["departureDate"],
                "train_type": m.get("train_type", "UNKNOWN"),
                "category": m.get("category", "UNKNOWN"),
                "line": m.get("line", ""),
                "operator": m.get("operator", "UNKNOWN"),
                "speed": l.get("speed", 0),
                "lat": lat,
                "lon": lon,
                "delay_min": m.get("delay_min"),
                "ts_ms": to_ms(l["timestamp"]),
            }
            lines.append(json.dumps(record))

        if lines:
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
        print(f"{datetime.now(timezone.utc):%H:%M:%S}  {len(lines)} new train positions")
        time.sleep(POLL_SECONDS)

    except Exception as e:
        print(f"Error: {e}")
        time.sleep(5)