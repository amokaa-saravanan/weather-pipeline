# Real-time Weather Pipeline: Kafka + Airflow (100% in the browser, free)

```
Open-Meteo API ──► Producer ──► Kafka topic "weather_raw" ──► Airflow DAG (every 5 min)
 (free, no key)    (30s loop)     (3 partitions)               consume → SQLite → aggregates/alerts → quality check
                                                                        │
                                                          Streamlit dashboard ◄┘
```

## Run it free in your browser (GitHub Codespaces)
1. Create a free GitHub account → New repository → **Upload files** → upload this whole folder
   (keep the structure; `.devcontainer`, `dags`, etc.).
2. On the repo page: green **Code** button → **Codespaces** → **Create codespace on main**.
   Choose the 2-core/8 GB machine. VS Code opens in your browser.
3. In the terminal at the bottom run:  `./setup.sh`
4. Wait 2–3 minutes, then open the **PORTS** tab and click the globe icon next to:
   - **8080** Airflow (login `admin` / `admin`) – DAG `weather_etl` runs every 5 min
   - **8081** Kafka UI – see topic `weather_raw`, messages, consumer group `airflow-weather-etl`
   - **8501** Dashboard – live tables and charts
5. Useful commands: `docker compose ps`, `docker compose logs -f producer`, `docker compose down`.

**Important:** the free tier gives limited hours per month (check github.com/settings/billing).
Stop the codespace when done (Codespaces menu → Stop) so you do not burn hours.

## What to show in a demo / report
- Producer logs → events flowing into Kafka
- Kafka UI → partitions, offsets, consumer lag dropping after each DAG run
- Airflow graph view: `consume_and_load → transform → quality_check`
- Kill the producer (`docker compose stop producer`) → after 30 min `quality_check` fails (data freshness alert)
- Dashboard with alerts for heat/wind/rain

## Ideas to extend
Swap SQLite for Postgres, add a second topic for alerts, add a dead-letter topic for bad messages, add Kafka Streams/ksqlDB.
