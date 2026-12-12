"""Layer 3: Publishes Hive-Partitioned Parquet Lakehouse to Hugging Face Datasets ($0 Unlimited Public Storage)."""
import os
from pathlib import Path
from huggingface_hub import HfApi

HF_TOKEN = os.getenv("HF_TOKEN", "")
HF_REPO_ID = os.getenv("HF_DATASET_REPO", "")


def publish() -> None:
    if not HF_TOKEN or not HF_REPO_ID:
        print("[INFO] HF_TOKEN or HF_DATASET_REPO not set; skipping Hugging Face upload (GitHub Releases still publishes).")
        return

    api = HfApi(token=HF_TOKEN)
    api.create_repo(repo_id=HF_REPO_ID, repo_type="dataset", exist_ok=True)
    lakehouse_dir = Path("data/lakehouse")
    if lakehouse_dir.exists():
        api.upload_folder(
            folder_path=str(lakehouse_dir),
            repo_id=HF_REPO_ID,
            repo_type="dataset",
            path_in_repo="lakehouse",
            commit_message="chore: automated 24x7 planetary parquet snapshot",
        )
        print(f"[OK] Uploaded Planetary Parquet Lakehouse -> https://huggingface.co/datasets/{HF_REPO_ID}")


if __name__ == "__main__":
    publish()
