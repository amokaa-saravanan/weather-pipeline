"""Airflow DAG: Kafka -> SQLite (raw) -> aggregates + alerts -> quality check.
Runs every 5 minutes. Offsets are committed only after rows are safely stored."""
import json, os, sqlite3, time
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("TOPIC", "weather_raw")
DB = os.getenv("WEATHER_DB", "/opt/airflow/data/weather.db")


def conn():
    c = sqlite3.connect(DB, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    return c


@dag(
    dag_id="weather_etl",
    schedule="*/5 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["kafka", "weather"],
)
def weather_etl():
    @task
    def consume_and_load() -> int:
        from confluent_kafka import Consumer

        c = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "airflow-weather-etl",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        c.subscribe([TOPIC])
        rows, deadline = [], time.time() + 45
        while len(rows) < 5000 and time.time() < deadline:
            m = c.poll(2.0)
            if m is None:
                if rows:
                    break  # drained the backlog
                continue
            if m.error():
                print("consumer error:", m.error())
                continue
            rows.append(json.loads(m.value()))

        db = conn()
        db.execute("""CREATE TABLE IF NOT EXISTS weather_raw(
            city TEXT, ts TEXT, temperature REAL, humidity REAL, wind_speed REAL,
            precipitation REAL, source TEXT, PRIMARY KEY(city, ts))""")
        db.executemany(
            "INSERT OR IGNORE INTO weather_raw VALUES(?,?,?,?,?,?,?)",
            [(r["city"], r["ts"], r["temperature"], r["humidity"], r["wind_speed"],
              r["precipitation"], r["source"]) for r in rows])
        db.commit()
        db.close()
        if rows:
            c.commit(asynchronous=False)  # commit offsets only after data is stored
        c.close()
        print(f"loaded {len(rows)} messages")
        return len(rows)

    @task
    def transform(n_loaded: int):
        db = conn()
        since = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(timespec="seconds")
        db.execute("DROP TABLE IF EXISTS city_stats")
        db.execute("""CREATE TABLE city_stats AS
            SELECT city, COUNT(*) AS readings,
                   ROUND(AVG(temperature),1) AS avg_temp, MIN(temperature) AS min_temp,
                   MAX(temperature) AS max_temp, ROUND(AVG(humidity),1) AS avg_humidity,
                   MAX(wind_speed) AS max_wind, ROUND(SUM(precipitation),1) AS total_rain
            FROM weather_raw WHERE ts >= ? GROUP BY city""", (since,))
        db.execute("""CREATE TABLE IF NOT EXISTS alerts(
            city TEXT, ts TEXT, alert_type TEXT, value REAL, PRIMARY KEY(city, ts, alert_type))""")
        db.execute("""INSERT OR IGNORE INTO alerts
            SELECT city, ts, 'HEAT (>40C)', temperature FROM weather_raw WHERE temperature > 40""")
        db.execute("""INSERT OR IGNORE INTO alerts
            SELECT city, ts, 'WIND (>40km/h)', wind_speed FROM weather_raw WHERE wind_speed > 40""")
        db.execute("""INSERT OR IGNORE INTO alerts
            SELECT city, ts, 'HEAVY RAIN (>10mm)', precipitation FROM weather_raw WHERE precipitation > 10""")
        db.commit()
        db.close()

    @task
    def quality_check():
        db = conn()
        (latest,) = db.execute("SELECT MAX(ts) FROM weather_raw").fetchone()
        (nulls,) = db.execute(
            "SELECT COUNT(*) FROM weather_raw WHERE temperature IS NULL OR humidity IS NULL").fetchone()
        db.close()
        if latest is None:
            raise ValueError("No data in weather_raw")
        age = datetime.now(timezone.utc) - datetime.fromisoformat(latest)
        if age > timedelta(minutes=30):
            raise ValueError(f"Data is stale: newest record is {age} old (is the producer running?)")
        if nulls:
            raise ValueError(f"{nulls} rows with NULL values")
        print(f"quality OK, newest record {age} old")

    transform(consume_and_load()) >> quality_check()


weather_etl()
