"""Streams live weather (Open-Meteo, free, no API key) into Kafka.
Falls back to simulated readings if the API is unreachable."""
import json, os, random, time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("TOPIC", "weather_raw")
INTERVAL = int(os.getenv("POLL_SECONDS", "30"))

CITIES = {
    "Chennai": (13.08, 80.27), "Mumbai": (19.08, 72.88), "Delhi": (28.61, 77.21),
    "Bengaluru": (12.97, 77.59), "Kolkata": (22.57, 88.36), "Hyderabad": (17.39, 78.49),
}
API = "https://api.open-meteo.com/v1/forecast"
CURRENT = "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation"


def ensure_topic():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for attempt in range(30):
        try:
            admin.list_topics(timeout=5)
            break
        except Exception as e:
            print(f"waiting for Kafka ({attempt}): {e}", flush=True)
            time.sleep(3)
    for t, f in admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)]).items():
        try:
            f.result()
            print(f"created topic {t}", flush=True)
        except Exception as e:
            print(f"topic {t}: {e}", flush=True)


def fetch_live():
    names = list(CITIES)
    r = requests.get(API, timeout=15, params={
        "latitude": ",".join(str(CITIES[c][0]) for c in names),
        "longitude": ",".join(str(CITIES[c][1]) for c in names),
        "current": CURRENT,
    })
    r.raise_for_status()
    data = r.json()
    data = data if isinstance(data, list) else [data]
    out = []
    for city, d in zip(names, data):
        c = d["current"]
        out.append({"city": city, "temperature": c["temperature_2m"],
                    "humidity": c["relative_humidity_2m"], "wind_speed": c["wind_speed_10m"],
                    "precipitation": c["precipitation"], "source": "open-meteo"})
    return out


def simulate():
    return [{"city": c, "temperature": round(random.uniform(18, 44), 1),
             "humidity": random.randint(30, 95), "wind_speed": round(random.uniform(0, 50), 1),
             "precipitation": round(random.choice([0, 0, 0, random.uniform(0, 15)]), 1),
             "source": "simulated"} for c in CITIES]


def main():
    ensure_topic()
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    while True:
        try:
            readings = fetch_live()
        except Exception as e:
            print(f"API failed ({e}); using simulated data", flush=True)
            readings = simulate()
        ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        for r in readings:
            r["ts"] = ts
            p.produce(TOPIC, key=r["city"], value=json.dumps(r))
        p.flush()
        print(f"{ts} sent {len(readings)} readings ({readings[0]['source']})", flush=True)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
