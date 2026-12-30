# Run proof — successful pipeline runs

The DAG `weekly_data_pipeline` (`dags/weekly_pipeline.py`) has completed end to end in Apache Airflow 2.9.1. This page records the evidence, copied from the Airflow task logs (`logs/dag_id=weekly_data_pipeline/...`).

Airflow runtime logs are written to `logs/` locally and are **not** committed to Git (see `.gitignore`).

## Latest verified run — 19 May 2026

- **Run ID:** `manual__2026-05-19T17:38:35.676858+00:00`
- **Trigger:** manual run in the Airflow UI
- **Result:** all 4 tasks `SUCCESS`

| Task | Start (UTC) | End (UTC) | Result |
|---|---|---|---|
| `run_booking_scraper` | 17:38:49 | 18:22:25 | SUCCESS (~43 min) |
| `run_talabat_scraper` | 17:38:53 | 17:52:13 | SUCCESS (~13 min) |
| `run_transform` | 18:22:28 | 18:22:31 | SUCCESS (3 s) |
| `run_save_to_supabase` | 18:22:32 | 18:22:43 | SUCCESS (11 s) |

Task graph: `run_booking_scraper` and `run_talabat_scraper` run in parallel, then `run_transform`, then `run_save_to_supabase`.

### 1. `run_booking_scraper` — 4 cities × 25 hotels = 100 hotels, 744 room rows

```text
✅ Reached target of 25 hotels.
💾 Saved 25 hotels   → Alexandria_2026-05-19_booking.csv
💾 Saved 140 room rows → Alexandria_2026-05-19_booking_rooms.csv
✅ Reached target of 25 hotels.
💾 Saved 25 hotels   → Cairo_2026-05-19_booking.csv
💾 Saved 183 room rows → Cairo_2026-05-19_booking_rooms.csv
✅ Reached target of 25 hotels.
💾 Saved 25 hotels   → Luxor_2026-05-19_booking.csv
💾 Saved 164 room rows → Luxor_2026-05-19_booking_rooms.csv
✅ Reached target of 25 hotels.
💾 Saved 25 hotels   → Sharm El Sheikh_2026-05-19_booking.csv
💾 Saved 257 room rows → Sharm El Sheikh_2026-05-19_booking_rooms.csv
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_booking_scraper, run_id=manual__2026-05-19T17:38:35.676858+00:00, execution_date=20260519T173835, start_date=20260519T173849, end_date=20260519T182225
```

### 2. `run_talabat_scraper` — 2 areas × 30 restaurants = 60 restaurants

```text
✅ Total unique restaurants found: 30
💾 Saved 30 restaurants → cairo_2026-05-19_talabat.csv
✅ Total unique restaurants found: 30
💾 Saved 30 restaurants → alex_2026-05-19_talabat.csv
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_talabat_scraper, run_id=manual__2026-05-19T17:38:35.676858+00:00, execution_date=20260519T173835, start_date=20260519T173853, end_date=20260519T175213
```

### 3. `run_transform` — merged and renamed 60 + 100 + 744 + 391 rows

```text
📂 Preparing: restaurants
  ✔ Loaded [alexandria]: alex_2026-05-19_talabat.csv
  ✔ Loaded [cairo]: cairo_2026-05-19_talabat.csv
  ✔ Saved 60 rows → restaurants.csv
📂 Preparing: hotels
  ✔ Loaded [alexandria]: Alexandria_2026-05-19_booking.csv
  ✔ Loaded [cairo]: Cairo_2026-05-19_booking.csv
  ✔ Loaded [luxor]: Luxor_2026-05-19_booking.csv
  ✔ Loaded [sharm]: Sharm El Sheikh_2026-05-19_booking.csv
  ✔ Saved 100 rows → hotels.csv
📂 Preparing: room_hotels
  ✔ Loaded [alexandria]: Alexandria_2026-05-19_booking_rooms.csv
  ✔ Loaded [cairo]: Cairo_2026-05-19_booking_rooms.csv
  ✔ Loaded [luxor]: Luxor_2026-05-19_booking_rooms.csv
  ✔ Loaded [sharm]: Sharm El Sheikh_2026-05-19_booking_rooms.csv
  ✔ Saved 744 rows → room_hotels.csv
📂 Preparing: places (column rename only)
  ✔ Saved 391 rows → places.csv
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_transform, run_id=manual__2026-05-19T17:38:35.676858+00:00, execution_date=20260519T173835, start_date=20260519T182228, end_date=20260519T182231
```

### 4. `run_save_to_supabase` — upserted all four tables

```text
Loading dim_hotels...
  ✅ dim_hotels — 100 rows loaded
Loading dim_room_hotel...
  ✅ dim_room_hotel — 744 rows loaded
Loading dim_restaurants...
  ✅ dim_restaurants — 60 rows loaded
Loading dim_places...
  ✅ dim_places — 391 rows loaded
🎉 All 4 tables loaded successfully!
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_save_to_supabase, run_id=manual__2026-05-19T17:38:35.676858+00:00, execution_date=20260519T173835, start_date=20260519T182232, end_date=20260519T182243
```

### Matching artifacts in the repository

The CSV files committed in this repository match the row counts logged above:

| Repository file | Data rows | Logged count |
|---|---|---|
| `scraping_scripts/Data_files/Alexandria_2026-05-19_booking.csv` | 25 | 25 hotels |
| `scraping_scripts/Data_files/Cairo_2026-05-19_booking.csv` | 25 | 25 hotels |
| `scraping_scripts/Data_files/Luxor_2026-05-19_booking.csv` | 25 | 25 hotels |
| `scraping_scripts/Data_files/Sharm El Sheikh_2026-05-19_booking.csv` | 25 | 25 hotels |
| `scraping_scripts/Data_files/*_2026-05-19_booking_rooms.csv` | 140 + 183 + 164 + 257 = 744 | 744 room rows |
| `scraping_scripts/Data_files/{alex,cairo}_2026-05-19_talabat.csv` | 30 + 30 = 60 | 60 restaurants |
| `database/Data_files/hotels.csv` | 100 | `dim_hotels` 100 |
| `database/Data_files/room_hotels.csv` | 744 | `dim_room_hotel` 744 |
| `database/Data_files/restaurants.csv` | 60 | `dim_restaurants` 60 |
| `database/Data_files/places.csv` | 391 | `dim_places` 391 |

## Earlier successful run — 10 May 2026

- **Run ID:** `manual__2026-05-10T08:43:36.375143+00:00`
- **Result:** all 4 tasks `SUCCESS`

| Task | Start (UTC) | End (UTC) | Result |
|---|---|---|---|
| `run_booking_scraper` | 08:43:41 | 09:32:23 | SUCCESS |
| `run_talabat_scraper` | 08:43:41 | 09:03:10 | SUCCESS |
| `run_transform` | 09:32:26 | 09:32:29 | SUCCESS |
| `run_save_to_supabase` | 09:32:30 | 09:32:41 | SUCCESS |

```text
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_booking_scraper, run_id=manual__2026-05-10T08:43:36.375143+00:00, execution_date=20260510T084336, start_date=20260510T084341, end_date=20260510T093223
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_talabat_scraper, run_id=manual__2026-05-10T08:43:36.375143+00:00, execution_date=20260510T084336, start_date=20260510T084341, end_date=20260510T090310
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_transform, run_id=manual__2026-05-10T08:43:36.375143+00:00, execution_date=20260510T084336, start_date=20260510T093226, end_date=20260510T093229
Marking task as SUCCESS. dag_id=weekly_data_pipeline, task_id=run_save_to_supabase, run_id=manual__2026-05-10T08:43:36.375143+00:00, execution_date=20260510T084336, start_date=20260510T093230, end_date=20260510T093241
```

Transform and load output of that run:

```text
  ✔ Saved 60 rows → restaurants.csv
  ✔ Saved 100 rows → hotels.csv
  ✔ Saved 693 rows → room_hotels.csv
  ✔ Saved 391 rows → places.csv

  ✅ dim_hotels — 100 rows loaded
  ✅ dim_room_hotel — 693 rows loaded
  ✅ dim_restaurants — 60 rows loaded
  ✅ dim_places — 391 rows loaded
```

## Failed attempt and fix — 19 May 2026

An earlier manual run (`manual__2026-05-19T10:37:08.828281+00:00`) and the scheduled run for 11 May (`scheduled__2026-05-11T08:00:00+00:00`) failed in `run_save_to_supabase` on the last table, `dim_places`:

```text
Loading dim_places...
postgrest.exceptions.APIError: {'message': 'numeric field overflow', 'code': '22003', 'hint': None, 'details': 'A field with precision 3, scale 1 must round to an absolute value less than 10^2.'}
```

`dim_places.reviews` was defined as `DECIMAL(3, 1)`, which cannot hold review counts (up to 10,526 in `places.csv`). The column types in `supabase/supabase_queries.sql` were widened (`rating DECIMAL(4, 1)`, `reviews DECIMAL(10, 1)`) and the manual re-run at 17:38 loaded all four tables successfully.
