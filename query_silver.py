import os
from dotenv import load_dotenv
import duckdb

load_dotenv()

endpoint = os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000")
secure = os.getenv("MINIO_SECURE", "false").lower() == "true"

con = duckdb.connect("orbit_workbench.duckdb")

con.execute(f"""
    SET s3_endpoint='{endpoint}';
    SET s3_access_key_id='{os.getenv("MINIO_ROOT_USER")}';
    SET s3_secret_access_key='{os.getenv("MINIO_ROOT_PASSWORD")}';
    SET s3_use_ssl={str(secure).lower()};
    SET s3_url_style='path';
""")

# Load Silver tables from MinIO into local DuckDB tables
tables = {
    "silver_users": "s3://silver/parquet/user_table/**/*.parquet",
    "silver_friends": "s3://silver/parquet/friends_table/**/*.parquet",
    "silver_posts": "s3://silver/parquet/posts_table/**/*.parquet",
    "silver_reactions": "s3://silver/parquet/reactions_table/**/*.parquet",
}

for name, path in tables.items():
    con.execute(f"""
        CREATE OR REPLACE TABLE {name} AS
        SELECT * FROM read_parquet('{path}')
    """)
    n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
    print(f"{name}: {n:,} rows loaded")

print("\nDone. Open the UI with:  duckdb -ui orbit_workbench.duckdb")