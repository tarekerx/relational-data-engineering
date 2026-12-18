import os
import shutil
from pathlib import Path
from dotenv import load_dotenv
import kagglehub

load_dotenv()

# 1. Download via kagglehub (cached on C: by default)
cached_path = Path(
    kagglehub.dataset_download("iqbalrony/relational-data-engineering")
)

# 2. Target directory inside your current working directory
target_dir = Path.cwd() / "data"
target_dir.mkdir(parents=True, exist_ok=True)

# 3. Copy files/folders from the kagglehub cache into ./data
shutil.copytree(cached_path, target_dir, dirs_exist_ok=True)

print("Cached at:", cached_path)
print("Copied to:", target_dir)