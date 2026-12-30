<div align="center">

<h1>Automated Dataflow Pipeline</h1>

<p>
  <strong>A containerized weekly ETL pipeline that scrapes hospitality and dining data from Egyptian cities with Selenium, transforms it with pandas, and upserts it into Supabase (PostgreSQL) — orchestrated by Apache Airflow.</strong>
</p>

<img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white"/>
<img src="https://img.shields.io/badge/Apache%20Airflow-2.9.1-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white"/>
<img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white"/>
<img src="https://img.shields.io/badge/Supabase-PostgreSQL-3ECF8E?style=for-the-badge&logo=supabase&logoColor=white"/>
<img src="https://img.shields.io/badge/Selenium-Chrome-43B02A?style=for-the-badge&logo=selenium&logoColor=white"/>
<br/>
<img src="https://img.shields.io/badge/Schedule-Weekly%20%C2%B7%20Mon%2008%3A00%20UTC-orange?style=for-the-badge"/>
<img src="https://img.shields.io/badge/Last%20verified%20run-19%20May%202026%20%C2%B7%204%2F4%20SUCCESS-brightgreen?style=for-the-badge"/>
<img src="https://img.shields.io/badge/Graduation%20Project-blueviolet?style=for-the-badge"/>

</div>

---

## Overview

The DAG `weekly_data_pipeline` runs every Monday and moves data through four steps:

| Source | Data collected | Coverage |
|---|---|---|
| **Booking.com** | Hotels (name, price, review score, URL, description, coordinates, distance) and room types (room name, guests, 5-night price, choices) | Alexandria, Cairo, Luxor, Sharm El Sheikh — 25 hotels per city |
| **Talabat** | Restaurants (name, location, cuisines, URL, item count, min/max/avg menu price) | Cairo and Alexandria listing areas — 30 restaurants per area |

The result is loaded into four dimension tables in a Supabase PostgreSQL database (star-schema DDL in `supabase/supabase_queries.sql`). It was built as a graduation project to practise web scraping, ETL, orchestration, containerization and cloud warehousing end to end.

### Verified runs

- **19 May 2026 — `manual__2026-05-19T17:38:35.676858+00:00`** — all 4 tasks `SUCCESS`: `dim_hotels` 100 rows, `dim_room_hotel` 744 rows, `dim_restaurants` 60 rows, `dim_places` 391 rows. Airflow logs and the matching CSV artifacts are documented in [`docs/RUN_PROOF.md`](docs/RUN_PROOF.md).
- **10 May 2026 — `manual__2026-05-10T08:43:36.375143+00:00`** — all 4 tasks `SUCCESS` (100 hotels, 693 rooms, 60 restaurants, 391 places).
- An earlier 19 May attempt failed on `dim_places` with `numeric field overflow` (`reviews` was `DECIMAL(3, 1)` but counts reach 10,526); the DDL was widened and the 17:38 re-run loaded all four tables — details in `docs/RUN_PROOF.md`.
- **Offline checks** — running `scripts/transformation_script.py` against the committed 2026-05-19 scraped CSVs reproduces the four `database/Data_files/*.csv` files exactly (60 / 100 / 744 / 391 rows, same columns), and `supabase/supabase_loader.py` was exercised with a stubbed Supabase client (same row counts, valid JSON payloads).

---

## Architecture

```text
┌─────────────────────────────── Docker Compose stack ────────────────────────────────┐
│                                                                                      │
│   postgres:13           redis:7.2            selenium/standalone-chrome              │
│   Airflow metadata      Celery broker        Selenium Grid :4444 · noVNC :7900       │
│        │                     │                          ▲                            │
│        └──────────┬──────────┘                          │ WebDriver                  │
│                   ▼                                     │                            │
│   Apache Airflow 2.9.1 (CeleryExecutor) ────────────────┘                            │
│   webserver (:8081 → 8080) · scheduler · worker · triggerer · init                  │
└──────────────────────────────────────────────────────────────────────────────────────┘
                                    │ runs DAG weekly_data_pipeline (Mon 08:00 UTC)
                                    ▼
      run_booking_scraper ──┐
                            ├──► run_transform ──► run_save_to_supabase ──► Supabase (PostgreSQL)
      run_talabat_scraper ──┘      (pandas)          (supabase-py upsert)    4 dimension tables
```

### Pipeline tasks

| Task | Script | What it does | Output |
|---|---|---|---|
| `run_booking_scraper` | `scripts/booking_scraper.py` | Drives remote Chrome through Selenium Grid; for each city collects up to 25 hotels and their room types for 10–15 Jul 2026 | `scraping_scripts/Data_files/{City}_{date}_booking.csv` and `{City}_{date}_booking_rooms.csv` |
| `run_talabat_scraper` | `scripts/talabat_scraper.py` | Scrapes Talabat listing pages (2 pages per area), follows each restaurant page for cuisines, item count and menu prices | `scraping_scripts/Data_files/{cairo,alex}_{date}_talabat.csv` |
| `run_transform` | `scripts/transformation_script.py` | For each dataset picks the newest file per city with `glob` + mtime, adds `city` and an integer `id`, merges the cities and renames columns to snake_case; `places.csv` is renamed in place (static reference data, not scraped weekly) | `database/Data_files/restaurants.csv`, `hotels.csv`, `room_hotels.csv`, `places.csv` |
| `run_save_to_supabase` | `supabase/supabase_loader.py` | Reads each CSV with pandas, converts rows to JSON (`df.to_json(orient="records")`, NaN → null) and upserts into the matching table | Rows in `dim_hotels`, `dim_room_hotel`, `dim_restaurants`, `dim_places` |

`run_booking_scraper` and `run_talabat_scraper` run in parallel; `run_transform` starts when both finish, then `run_save_to_supabase`. The DAG is defined in `dags/weekly_pipeline.py` (`dag_id="weekly_data_pipeline"`, `schedule_interval="0 8 * * 1"`, `catchup=False`, 1 retry with a 5-minute delay). A full run takes roughly 45 minutes, almost all of it in the Booking.com scraper.

### Repository layout

```text
Automated_Dataflow_Pipeline/
├── dags/
│   └── weekly_pipeline.py            # DAG: weekly_data_pipeline
├── scripts/
│   ├── booking_scraper.py            # Booking.com hotels + rooms scraper (Selenium)
│   ├── talabat_scraper.py            # Talabat restaurants scraper (Selenium + BeautifulSoup)
│   └── transformation_script.py      # pandas merge / rename -> database/Data_files
├── supabase/
│   ├── supabase_loader.py            # CSV -> Supabase upsert (reads credentials from env)
│   └── supabase_queries.sql          # Star-schema DDL + migrations
├── database/
│   └── Data_files/                   # Transformed CSVs + places.csv (loaded to Supabase)
├── scraping_scripts/                 # Prototype notebooks + raw scraped CSVs
│   ├── booking_script.ipynb
│   ├── talabat_script.ipynb
│   └── Data_files/
├── cleaning_Data/                    # Early merged CSVs + transformation_script.ipynb prototype
├── docs/
│   └── RUN_PROOF.md                  # Quoted Airflow logs from successful runs
├── docker-compose.yaml               # Airflow + Postgres + Redis + Selenium Chrome stack
├── .env.example                      # Environment template (copy to .env)
└── README.md
```

---

## Data model

`supabase/supabase_queries.sql` creates four dimension tables plus a `fact_trips` bridge table. The DAG loads the four dimensions; `fact_trips` is defined in the DDL but **not populated** by this pipeline yet.

| Table | Rows (19 May 2026 run) | Columns |
|---|---|---|
| `dim_hotels` | 100 | `hotel_id` PK, `city`, `hotel_name`, `price`, `review_score`, `hotel_url`, `description`, `latitude`, `longitude`, `distance_km` |
| `dim_room_hotel` | 744 | `room_id` PK, `hotel_id` FK, `city`, `hotel_name`, `hotel_url`, `room_name`, `number_of_guests`, `price_5_nights`, `your_choices`, `features` |
| `dim_restaurants` | 60 | `restaurant_id` PK, `city`, `restaurant_name`, `location`, `cuisines`, `url`, `total_items`, `prices_list`, `min_price`, `max_price`, `avg_price` |
| `dim_places` | 391 | `place_id` PK, `city`, `title`, `rating`, `reviews`, `description`, `tips`, `address`, `timings`, `ticket_price`, `avg_ticket_price` |
| `fact_trips` | 0 (not loaded) | `trip_id` PK, `hotel_id` FK, `room_id` FK, `restaurant_id` FK, `place_id` FK |

Notes:
- The loader sends the columns present in the CSVs. `dim_room_hotel.hotel_id` and `features` exist in the DDL but are nullable and not filled by the current CSV (`room_hotels.csv` carries `hotel_name` / `hotel_url` instead).
- `dim_places` rating/review columns are `DECIMAL(4, 1)` / `DECIMAL(10, 1)`; the `ALTER TABLE` migration at the end of `supabase_queries.sql` widens existing databases that used the original `DECIMAL(3, 1)`.
- `price_5_nights` and `number_of_guests` are kept as text because the scraped values are display strings such as `"EGP 28,526"` and `"Max. people: 2"`.

---

## Tech stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.9.1 (CeleryExecutor), DAG `weekly_data_pipeline` |
| Containers | Docker Compose: Airflow (webserver, scheduler, worker, triggerer, init), PostgreSQL 13, Redis 7.2, `selenium/standalone-chrome` |
| Scraping | Python, Selenium WebDriver (remote Grid), BeautifulSoup, pandas |
| Transformation | pandas, `glob`-based latest-file discovery |
| Warehouse | Supabase (PostgreSQL) via `supabase-py` upserts |
| Metadata DB / broker | PostgreSQL 13 / Redis 7.2 |

Python dependencies for the Airflow containers are installed at startup through `_PIP_ADDITIONAL_REQUIREMENTS` in `.env` (`selenium beautifulsoup4 geopy supabase`).

---

## Setup

### Prerequisites

- Docker Desktop with Compose v2, at least 4 GB RAM and 10 GB disk available
- A Supabase project (free tier works)

### 1. Clone and configure environment

```bash
git clone https://github.com/kirlosmagdy/Automated_Dataflow_Pipeline.git
cd Automated_Dataflow_Pipeline
cp .env.example .env
```

Fill in `.env`:

```env
AIRFLOW_UID=50000
AIRFLOW_IMAGE_NAME=apache/airflow:2.9.1
_PIP_ADDITIONAL_REQUIREMENTS=selenium beautifulsoup4 geopy supabase

SUPABASE_URL=https://your-project-ref.supabase.co
SUPABASE_KEY=sb_secret_your_secret_key_here
```

`docker compose` reads `.env` and passes `SUPABASE_URL` and `SUPABASE_KEY` into the Airflow containers. `.env` is git-ignored; only `.env.example` is tracked.

### 2. Create the Supabase tables

Run `supabase/supabase_queries.sql` in the Supabase SQL editor (or `psql`). It creates `dim_hotels`, `dim_room_hotel`, `dim_restaurants`, `dim_places` and `fact_trips` if they do not exist, and applies the column migrations at the end.

### 3. Start the stack

```bash
docker compose up airflow-init       # one-off DB migration + admin user
docker compose up -d                 # start all services
```

| Service | URL / port |
|---|---|
| Airflow webserver | http://localhost:8081 (login `airflow` / `airflow`) |
| Selenium Grid | http://localhost:4444 (mapped to host) |
| Selenium noVNC (live browser view) | http://localhost:7900 |
| Celery Flower (optional, `docker compose --profile flower up -d`) | http://localhost:5555 |

### 4. Run the pipeline

In the Airflow UI, unpause and trigger `weekly_data_pipeline`; or from the CLI:

```bash
docker compose exec airflow-webserver airflow dags trigger weekly_data_pipeline
```

Once unpaused, the DAG also runs automatically every Monday at 08:00 UTC.

---

## What was fixed along the way

| Problem | Fix |
|---|---|
| Concurrent Selenium sessions timing out | Set `SE_NODE_MAX_SESSIONS=5`, `SE_NODE_OVERRIDE_MAX_SESSIONS=true`, `SE_SESSION_REQUEST_TIMEOUT=300` and `SE_NODE_SESSION_TIMEOUT=3600` on `selenium-chrome`; added a healthcheck the worker waits for |
| Overnight scrapes breaking the transform | Replaced today's-date filenames with `glob` patterns + newest modification time (`find_latest_file`) |
| NaN values in CSV → invalid JSON for PostgREST | Rows are serialised with `df.to_json(orient="records")` and parsed back, so NaN becomes `null` |
| `numeric field overflow` on `dim_places` (PostgreSQL 22003) | `reviews` is a count (up to 10,526 in `places.csv`), not a `DECIMAL(3, 1)`; widened to `DECIMAL(10, 1)` (rating to `DECIMAL(4, 1)`) with `ALTER TABLE` migrations |
| Supabase credentials committed to source control | Loader reads `SUPABASE_URL` / `SUPABASE_KEY` from the environment; the old key was removed from Git history — rotate any key from an earlier clone |

---

## Known limitations and next steps

- Scrapers depend on the live HTML of Booking.com and Talabat; layout/captcha changes can break selectors, and scraping is subject to each site's terms of service. The scripts pause between requests and the Booking scraper uses a 3-thread pool for hotel details, so a full run still takes ~45 minutes.
- `fact_trips` is DDL-only and `dim_room_hotel.hotel_id` is not populated; deriving it from `hotel_name` + `city` is the natural next step.
- `places.csv` is static reference data, not refreshed by the DAG.
- Talabat covers two areas (Cairo and Alexandria); Booking check-in/check-out dates are fixed constants in `booking_scraper.py`.
- Loads are full-table upserts keyed on the generated integer `id`, not incremental/change-data-capture loads.
- No automated test suite or CI is configured; verification is the run logs in `docs/RUN_PROOF.md` plus the offline transform/loader checks.

---

## Author

**Kirlos Magdy** — Data Engineering student, Egypt

[![GitHub](https://img.shields.io/badge/GitHub-kirlosmagdy-181717?style=flat-square&logo=github)](https://github.com/kirlosmagdy)
