# Relational Data Engineering

A learning project built around a small medallion pipeline: raw CSV files land in a local MinIO Bronze bucket, then Python and Polars clean them into Parquet objects in Silver.

I am using this project to understand the practical decisions behind data engineering: where files go, how object keys are designed, which cleaning rules belong to each table, and how raw data can remain available for replay.

The Bronze and initial Silver paths are implemented. Gold business models and the dashboard are still ahead. This is a work in progress, not a production-ready platform.

## Dataset

The project uses [Relational Data Engineering](https://www.kaggle.com/datasets/iqbalrony/relational-data-engineering) by Iqbal Rony on Kaggle.

The dataset contains four social-network tables:

- `user_table`
- `friends_table`
- `posts_table`
- `reactions_table`

Downloaded data is stored locally under `data/` and is ignored by Git.

## Pipeline

```text
Kaggle dataset
      |
      v
Local CSV files in data/
      |
      v
MinIO Bronze bucket
Raw objects under csv/{table_name}/{date}
      |
      v
Python + Polars
Download, convert, clean, and deduplicate
      |
      v
MinIO Silver bucket
Parquet objects under parquet/{table_name}/{date}
      |
      v
Gold business models and dashboard (planned)
```

The Silver pipeline reads Bronze but never deletes Bronze objects. Temporary local files can be removed after a successful Silver upload.

## What is implemented

- Local MinIO through Docker Compose
- Creation of the `bronze`, `silver`, and `gold` buckets
- Dataset download through `kagglehub`
- Raw file uploads to Bronze
- CSV-to-Parquet conversion with Polars
- Shared cleaning for column names, strings, nulls, and duplicates
- Initial table-specific cleaning for users, posts, and reactions
- Parquet uploads to Silver
- Guards that skip missing inputs and empty cleaning results

The cleaning rules for friends, posts, and reactions are still being refined.

## Requirements

- Windows with PowerShell for the commands below
- Python 3.11 or newer recommended
- Docker Desktop with Docker Compose
- A Kaggle account and API token

## Setup

Clone the repository and open its root directory:

```powershell
git clone https://github.com/tarekerx/relational-data-engineering.git
Set-Location relational-data-engineering
```

Create and activate a virtual environment:

```powershell
py -m venv .venv
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
```

Install the Python dependencies:

```powershell
python -m pip install --upgrade pip
python -m pip install kagglehub minio polars python-dotenv
```

Create your local environment file:

```powershell
Copy-Item .env.example .env
notepad .env
```

Fill in your own values:

```dotenv
MINIO_ROOT_USER=your_minio_user
MINIO_ROOT_PASSWORD=your_minio_password
KAGGLE_API_TOKEN=your_kaggle_api_token
```

Optional MinIO settings:

```dotenv
MINIO_ENDPOINT=127.0.0.1:9000
MINIO_SECURE=false
```

Never commit `.env` or your real Kaggle credentials.

## Run the pipeline

Run every command from the repository root.

Start MinIO:

```powershell
docker compose up -d
```

The MinIO API is available at `http://127.0.0.1:9000`, and the console is at `http://127.0.0.1:9001`.

Create the buckets:

```powershell
python minio_configrations.py
```

Download and copy the Kaggle dataset into `data/`:

```powershell
python kaggle_load_data.py
```

Upload the source files to Bronze:

```powershell
python bronze.py
```

Run the Bronze-to-Silver pipeline:

```powershell
python bronze_to_silver.py
```

To reduce object-key collisions during repeated Bronze ingestion runs, include a timestamp:

```powershell
python -c "from bronze import upload_to_bronze; upload_to_bronze(include_time=True)"
```

Stop MinIO when you are finished:

```powershell
docker compose down
```

The named Docker volume keeps MinIO data between restarts. Do not use `docker compose down -v` unless you intend to delete that local volume.

## Object layout

A Bronze object key looks like:

```text
csv/user_table/2026-12-18
```

A Silver object key looks like:

```text
parquet/user_table/2026-12-18
```

The Silver object contains Parquet data even though the key does not end in `.parquet`.

Dates and timestamps are generated in the `Asia/Riyadh` timezone. Bronze and Silver dates represent when their respective jobs run, so they can differ.

## Current cleaning behavior

Shared cleaning can normalize column names, trim strings, drop nulls, and remove duplicates. Deduplication is applied again after files are combined so matching rows from different files do not survive separately.

Current table behavior includes:

- Users: string normalization, deduplication by `surname` and `name`, and conversion of `subscription date` from Unix seconds to a date.
- Friends: common cleaning and exact-row deduplication.
- Posts: common cleaning, exact-row deduplication, and conversion of `post date` from Unix seconds to a date.
- Reactions: common cleaning, exact-row deduplication, and conversion of `reaction date` from Unix seconds to a date.

These rules are part of the learning process and have not all been finalized.

## Project files

| File | Purpose |
| --- | --- |
| `docker-compose.yml` | Runs local MinIO and configures its persistent volume. |
| `minio_configrations.py` | Loads settings, creates the MinIO client, and creates buckets. |
| `kaggle_load_data.py` | Downloads the Kaggle dataset and copies it into `data/`. |
| `bronze.py` | Uploads local source files into Bronze. |
| `bronze_to_silver.py` | Converts, cleans, concatenates, and uploads Silver Parquet objects. |
| `check_silver.py` | Contains an experimental Polars query for inspecting user dates. |
| `test.py` | A scratch script for trying user-table transformations. |
| `learned.md` | Personal notes on medallion architecture, object storage, partitioning, and file formats. |
| `.env.example` | Documents required environment variables without real credentials. |

`test.py` and `check_silver.py` are experiments, not an automated test suite.

## Known limitations

- Every run currently lists and processes all objects under each table's Bronze prefix. A processed-object manifest or watermark has not been added yet.
- The default Bronze key contains only the date. Uploading the same table again on the same day can reuse and overwrite that key, which conflicts with the goal of append-only Bronze ingestion. Use `include_time=True` when testing repeated loads.
- Silver keys also default to the current date. A same-day rerun for a table can overwrite its Silver object.
- Cleaning rules and table grain still need review.
- There is no automated test suite, retry framework, or failure manifest.
- Gold models and the business dashboard have not been implemented.
- Python dependencies are listed in this README but are not pinned in a `requirements.txt` file yet.

## Next steps

- Track processed Bronze objects using their keys and ETags.
- Make Bronze ingestion append-only and define Silver rerun behavior.
- Finalize table-specific cleaning rules and expected schemas.
- Add data-quality checks, reject handling, and automated tests.
- Pin project dependencies.
- Build Gold business aggregates and connect a dashboard.

## Learning notes

The repository also includes `learned.md`, where I record concepts and open questions as I work through them. Some notes describe the target architecture rather than behavior that is already implemented in the code.
