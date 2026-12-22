# Relational Data Engineering

This is my hands-on data engineering project built around a social-network dataset and a medallion pipeline (Bronze → Silver → Gold). Everything runs locally on my Windows machine using Docker, MinIO, Python, and Polars, and ends up in Power BI.

I'm building this to learn how data engineering actually works when you touch it yourself — where raw files should live, how to name object keys so you don't overwrite yesterday's load, which cleaning rules make sense for each table, and what to do when the source data doesn't cooperate with textbook design.

It works end to end right now, but it is still a learning project, not a production platform. I keep notes on what breaks and what I learn in [`journey.md`](./journey.md) and [`learned.md`](./learned.md).

## The data

The dataset is [Relational Data Engineering](https://www.kaggle.com/datasets/iqbalrony/relational-data-engineering) by Iqbal Rony on Kaggle. It simulates a small social network with four tables:

- `user_table`
- `friends_table`
- `posts_table`
- `reactions_table`

Downloaded CSVs sit locally in `data/` and are ignored by Git.

## How the pipeline flows

```text
Kaggle dataset
      |
      v
Local CSVs in data/
      |
      v
MinIO Bronze bucket (raw CSVs — never deleted by downstream jobs)
csv/{table_name}/{date}
      |
      v
Python + Polars (clean, normalize, deduplicate, convert to Parquet)
      |
      v
MinIO Silver bucket (clean Parquet)
parquet/{table_name}/{date}
      |
      v
Gold layer — fact & dimension tables (Parquet in MinIO + local DuckDB)
      |
      v
Power BI dashboard (reads Gold Parquet straight from MinIO)
```

Silver only reads from Bronze — it never deletes the raw files, so I can always replay a transformation. Gold builds four analytics-ready tables from the latest Silver files: `dim_users`, `dim_friends`, `fact_posts`, and `fact_reactions`.

### One messy problem I ran into in Gold

The `user_table` has no user ID column, which makes joining facts to a user dimension painful. I generated surrogate keys based on the unique rows in `user_table` and dropped records that couldn't be matched cleanly. It's not a perfect long-term design, and I know that — but it let me keep building and understand the tradeoff instead of getting stuck chasing a textbook-perfect schema. I wrote more about that day in `journey.md`.

## What's working today

- Local MinIO via Docker Compose, with `bronze`, `silver`, and `gold` buckets
- Automated Kaggle download via `kagglehub`
- Bronze ingestion with optional timestamps to avoid same-day overwrites
- Bronze-to-Silver cleaning and Parquet conversion in Polars:
  - shared cleanup for column names, whitespace, nulls, and duplicates
  - Unix-timestamp-to-date conversions for user subscriptions, posts, and reactions
  - guards against missing inputs or empty outputs
- Gold fact/dimension modeling (`gold.py`) with basic validation, saved locally in `gold_local/` and uploaded to MinIO Gold
- Local DuckDB file (`orbit_workbench.duckdb`) for quick SQL checks on the data
- Power BI loading Gold Parquet directly from MinIO using a Python script (setup in [`power_bi.md`](./power_bi.md))

Still refining: friends/posts/reactions cleaning rules, proper grain decisions, and the Power BI dashboard visuals.

## Setup

Commands below are for **Windows PowerShell**, run from the repo root.

You need Python 3.11+, Docker Desktop (with Compose running), and a Kaggle API token.

```powershell
git clone https://github.com/tarekerx/relational-data-engineering.git
Set-Location relational-data-engineering

py -m venv .venv
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1

python -m pip install --upgrade pip
python -m pip install kagglehub minio polars python-dotenv duckdb
```

Create your `.env` from the example and add your own values (never commit `.env`):

```powershell
Copy-Item .env.example .env
notepad .env
```

```dotenv
MINIO_ROOT_USER=your_minio_user
MINIO_ROOT_PASSWORD=your_minio_password
KAGGLE_API_TOKEN=your_kaggle_api_token

# Optional — defaults work for local Docker
MINIO_ENDPOINT=127.0.0.1:9000
MINIO_SECURE=false
```

## Running it step by step

```powershell
# 1. Start MinIO (API on :9000, web console on :9001)
docker compose up -d

# 2. Create the buckets
python minio_configrations.py

# 3. Download the Kaggle dataset into data/
python kaggle_load_data.py

# 4. Upload raw CSVs to Bronze
python bronze.py

# 5. Clean and convert Bronze -&gt; Silver Parquet
python bronze_to_silver.py

# 6. Build and upload the Gold fact/dimension tables
python gold.py
```

Re-running Bronze on the same day can reuse the same date-based key. To keep separate loads distinct during testing:

```powershell
python -c "from bronze import upload_to_bronze; upload_to_bronze(include_time=True)"
```

When you're done, stop MinIO with `docker compose down`. The named volume keeps your data between restarts — only run `docker compose down -v` if you actually want to wipe it.

For connecting Power BI to the Gold bucket, follow [`power_bi.md`](./power_bi.md). Short version: Power BI runs a Python script (`boto3` + `pandas` + `pyarrow`) that reads the Parquet files under `gold/parquet/&lt;table_name&gt;/` using credentials from a local `.env` file.

## Object layout & dates

- Bronze keys: `csv/user_table/2026-12-18`
- Silver keys: `parquet/user_table/2026-12-18`
- Gold keys: `parquet/dim_users/&lt;file&gt;.parquet` (inside the `gold` bucket)

Silver objects are real Parquet files even without the `.parquet` extension in the key. All dates and timestamps use the `Asia/Riyadh` timezone, and Bronze/Silver dates reflect when each job ran — so they can differ if you run them on different days.

## Project files

| File | What it does |
| --- | --- |
| `docker-compose.yml` | Runs local MinIO with a persistent volume |
| `minio_configrations.py` | Loads `.env`, creates the MinIO client and buckets (yes, the filename typo is staying for now) |
| `kaggle_load_data.py` | Downloads the dataset from Kaggle into `data/` |
| `bronze.py` | Uploads local CSVs to the Bronze bucket |
| `bronze_to_silver.py` | Cleans, deduplicates, and uploads Silver Parquet |
| `gold.py` | Builds `dim_users`, `dim_friends`, `fact_posts`, `fact_reactions` and uploads them to Gold |
| `query_silver.py` | Helper for querying/inspecting Silver tables |
| `check_silver.py` / `test.py` | Scratch scripts I use to test Polars logic — not a real test suite |
| `power_bi.md` | Step-by-step guide to loading Gold into Power BI Desktop via Python |
| `orbit_workbench.duckdb` | Local DuckDB database for ad-hoc SQL queries |
| `journey.md` | Daily log of what I built, what broke, and what I learned |
| `learned.md` | Longer concept notes on medallion architecture, object storage, and file formats |
| `.env.example` | Template for environment variables |

## Honest limitations (what I still want to fix)

- **Reprocessing:** Bronze-to-Silver currently lists and processes everything under a table's prefix instead of tracking processed objects by key/ETag.
- **Overwrites:** Default Bronze and Silver keys only include the date, so same-day reruns can overwrite earlier objects.
- **IDs & grain:** User surrogate keys in Gold are a workaround for missing source IDs, and cleaning rules still need tightening.
- **Engineering basics:** No pinned `requirements.txt`, no automated tests, no retry logic or dead-letter/failure handling yet.

## Next steps

1. Track processed Bronze objects with keys/ETags so reruns only process new data.
2. Make Bronze truly append-only and decide how Silver handles reruns.
3. Pin dependencies in `requirements.txt` and write real unit tests with data-quality checks.
4. Finish polishing the Power BI dashboard and document the final KPIs with screenshots here.

---

*Personal learning project — feedback and suggestions are welcome.*