# Power BI Handoff — Loading the Gold Layer from MinIO

## Overview

The gold data is already stored as Parquet files in MinIO. Power BI Desktop connects to MinIO through **Python**, loads each table folder into a pandas DataFrame, and imports all four tables into the report.

You only need to configure the Python environment and `.env` credentials, then run the script under **Get Data → Python script**.

---

## 1. MinIO connection details

- **S3 API endpoint:** `http://localhost:9000` (this is the API endpoint, not the MinIO web console port)
- **Bucket:** `gold`
- **Files:** Parquet, inside four prefixes

Expected structure:

```text
gold/
└── parquet/
    ├── dim_friends/
    │   └── *.parquet
    ├── dim_users/
    │   └── *.parquet
    ├── fact_posts/
    │   └── *.parquet
    └── fact_reactions/
        └── *.parquet
```

Important: `gold` is the **bucket**. `parquet/dim_users/` and the other paths are **prefixes (folders)**, not buckets. Do not pass `dim_users` as the S3 `Bucket` value.

If Power BI runs on a different machine from MinIO, replace `localhost` in `MINIO_ENDPOINT` with the machine that hosts MinIO (and make sure port `9000` is reachable).

---

## 2. Required Python libraries

In Power BI Desktop, open **File → Options and settings → Options → Python scripting** and note which Python home/interpreter Power BI is configured to use.

Install these packages into **that same Python environment** using its interpreter (the example below assumes the default `python` command is the configured one):

```powershell
python -m pip install boto3 pandas pyarrow python-dotenv
```

Library purposes:

- `boto3` — S3-compatible client for MinIO
- `pandas` — creates the DataFrames that Power BI imports
- `pyarrow` — reads Parquet files (also required by `pandas.read_parquet`)
- `python-dotenv` — reads credentials from `.env` without hardcoding them in the Power BI script

Optional package verification:

```powershell
python -c "import boto3, pandas, pyarrow, dotenv; print('All packages OK')"
```

---

## 3. `.env` credentials file — required

There is a **`.env` file** containing the MinIO keys. Create it if it is not already present, and do not commit it to Git.

Place it in a fixed, known folder (for example, the same project folder as your `.pbix` file). Its contents must be:

```dotenv
MINIO_ENDPOINT=http://localhost:9000
MINIO_ACCESS_KEY=YOUR_MINIO_ACCESS_KEY
MINIO_SECRET_KEY=YOUR_MINIO_SECRET_KEY
MINIO_BUCKET=gold
```

Replace `YOUR_MINIO_ACCESS_KEY` and `YOUR_MINIO_SECRET_KEY` with the real MinIO credentials. Keep `MINIO_BUCKET=gold` unless the bucket is intentionally changed.

If this project is inside a Git repository, add this line to `.gitignore`:

```gitignore
.env
```

Because Power BI does not guarantee a predictable working directory when executing a Python script, the loader below uses the **absolute path** to `.env`. Update `ENV_PATH` to match where the `.env` file actually lives.

---

## 4. Power BI Python script

In Power BI Desktop, go to **Home → Get data → More... → Other → Python script**.

Paste the script below and update `ENV_PATH` before clicking **OK**:

```python
import os
from io import BytesIO

import boto3
import pandas as pd
from dotenv import load_dotenv

# Absolute path to the .env file. Update this for your machine.
ENV_PATH = r"C:\path\to\project\.env"

if not os.path.isfile(ENV_PATH):
    raise FileNotFoundError(f".env file was not found at: {ENV_PATH}")

load_dotenv(dotenv_path=ENV_PATH)

endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
access_key = os.environ["MINIO_ACCESS_KEY"]
secret_key = os.environ["MINIO_SECRET_KEY"]
bucket = os.getenv("MINIO_BUCKET", "gold")

s3 = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=access_key,
    aws_secret_access_key=secret_key
)


def read_parquet_prefix(prefix):
    """Download and combine all Parquet objects directly under one prefix."""
    dataframes = []
    continuation_token = None

    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            kwargs["ContinuationToken"] = continuation_token

        response = s3.list_objects_v2(**kwargs)

        for obj in response.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
                dataframes.append(pd.read_parquet(BytesIO(body)))

        if response.get("IsTruncated") and response.get("NextContinuationToken"):
            continuation_token = response["NextContinuationToken"]
        else:
            break

    if not dataframes:
        raise ValueError(f"No .parquet files found in s3://{bucket}/{prefix}")

    return pd.concat(dataframes, ignore_index=True)


dim_friends = read_parquet_prefix("parquet/dim_friends/")
dim_users = read_parquet_prefix("parquet/dim_users/")
fact_posts = read_parquet_prefix("parquet/fact_posts/")
fact_reactions = read_parquet_prefix("parquet/fact_reactions/")
```

### Loading in Power BI

1. Click **OK** and wait for Power BI's Python runtime to finish.
2. In the **Navigator** dialog, tick all four datasets:
   - `dim_friends`
   - `dim_users`
   - `fact_posts`
   - `fact_reactions`
3. Click **Load** (or **Transform Data** first if columns or data types need cleaning).
4. Credentials stay in `.env` — do not paste secret keys directly into the Power BI Python script.

---

## 5. Data model setup after loading

Open **Model view** and verify these relationships. Cardinality is one-to-many, with `dim_users` on the `1` side.

| One side (`1`) | Many side (`*`) | Cross-filter direction |
|---|---|---|
| `dim_users[user_id]` | `fact_posts[user_id]` | Single (`dim_users` → fact) |
| `dim_users[user_id]` | `fact_reactions[user_id]` | Single (`dim_users` → fact) |
| `dim_users[user_id]` | `dim_friends[user_id]` | Single (`dim_users` → `dim_friends`) |

If `dim_users` and `fact_reactions` are not connected, drag `dim_users[user_id]` onto `fact_reactions[user_id]`. Without this line, filters on `dim_users` will not filter reactions.

Note: `dim_friends` contains `user_id` and `friend_id`, so it behaves more like a friendship/bridge table than a standard user dimension. Do not connect `fact_posts` directly to `fact_reactions` just to relate facts to facts.

---

## 6. Building the dashboard

Once the four tables are loaded and related, the analyst can build the report canvas in Power BI (KPI cards, date slicer, activity over time, posts by user, reactions per post, and user details). Useful DAX measures can be added through **Modeling → New measure**, for example:

```DAX
Total Users = DISTINCTCOUNT(dim_users[user_id])
Total Posts = COUNTROWS(fact_posts)
Total Reactions = COUNTROWS(fact_reactions)
Average Age = AVERAGE(dim_users[age])
Total Friendships = COUNTROWS(dim_friends)
Avg Posts per User = DIVIDE([Total Posts], [Total Users])
Reactions per Post = DIVIDE([Total Reactions], [Total Posts])
```

For a single date slicer controlling both posts and reactions, create a shared date table under **Modeling → New table**:

```DAX
Dates = CALENDARAUTO()
```

Then connect `Dates[Date]` to `fact_posts[post_date]` and `fact_reactions[creation_date]` as `1:*` single-direction relationships, and add `Dates[Date]` to a date slicer.

---

## Troubleshooting

- **`FileNotFoundError: .env file was not found`:** `ENV_PATH` is wrong or `.env` has a hidden extension such as `.env.txt`. Check it with `Get-ChildItem -Force` in PowerShell.
- **`InvalidBucketName`:** A folder such as `dim_users` was used as a bucket name. `Bucket` must be `gold`; folder paths belong in `Prefix`.
- **Package/module missing inside Power BI:** The packages were installed into a different Python interpreter from the one configured in Power BI's Python scripting settings.
- **Access denied / signature error:** Wrong `MINIO_ACCESS_KEY` or `MINIO_SECRET_KEY` in `.env`, or Power BI is loading a different `.env` file.
- **Connection refused:** Wrong endpoint host/port, MinIO is not running, or MinIO is remote while `.env` points to `localhost`.
