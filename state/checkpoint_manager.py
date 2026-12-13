"""Layer 1 (v9): Stateful Cursor & Checkpoint Manager ($0 Persistent Across Ephemeral CI Runners)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import requests

CHECKPOINT_PATH = Path(os.getenv("CRAWL_CHECKPOINTS_PATH", "state/crawl_checkpoints.json"))
SHARD_STATE_DIR = Path(os.getenv("SHARD_STATE_DIR", "state/shards"))
REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
V9_RELEASE_TAG = os.getenv("V9_RELEASE_TAG", "latest-planetary-v9")
HF_DATASET_REPO = os.getenv("HF_DATASET_REPO", "").strip()


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def bootstrap_remote_checkpoints(dest: Path = CHECKPOINT_PATH) -> bool:
    if dest.exists() and dest.stat().st_size > 2:
        return True
    dest.parent.mkdir(parents=True, exist_ok=True)
    urls: list[str] = []
    if HF_DATASET_REPO:
        urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/state/crawl_checkpoints.json")
    urls.append(f"https://github.com/{REPO}/releases/download/{V9_RELEASE_TAG}/crawl_checkpoints.json")

    for url in urls:
        try:
            r = requests.get(url, timeout=20)
            if r.status_code == 200:
                parsed = r.json()
                if isinstance(parsed, dict) and "cursors" in parsed:
                    dest.write_text(json.dumps(parsed, indent=2), encoding="utf-8")
                    print(f"[checkpoint-v9] Bootstrapped checkpoints from {url}")
                    return True
        except Exception:
            continue
    return False


def load_checkpoints(path: Path = CHECKPOINT_PATH, bootstrap_remote: bool = True) -> dict:
    if bootstrap_remote and not path.exists():
        bootstrap_remote_checkpoints(path)
    if path.exists() and path.stat().st_size > 2:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("cursors", {})
                return data
        except Exception:
            pass
    return {"version": "v9", "updated_at_utc": _utc_now(), "cursors": {}}


def save_checkpoints(data: dict, path: Path = CHECKPOINT_PATH) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    data["version"] = "v9"
    data["updated_at_utc"] = _utc_now()
    path.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
    return path


def get_cursor(key: str, default_page: int = 1, path: Path = CHECKPOINT_PATH, bootstrap_remote: bool = True) -> dict:
    data = load_checkpoints(path=path, bootstrap_remote=bootstrap_remote)
    entry = data["cursors"].get(key)
    if isinstance(entry, dict):
        return {
            "last_page": int(entry.get("last_page", default_page)),
            "next_cursor": entry.get("next_cursor"),
            "last_cc_index": entry.get("last_cc_index"),
            "last_run_utc": entry.get("last_run_utc"),
            "total_discovered_cumulative": int(entry.get("total_discovered_cumulative", 0)),
        }
    return {
        "last_page": default_page,
        "next_cursor": None,
        "last_cc_index": None,
        "last_run_utc": None,
        "total_discovered_cumulative": 0,
    }


def advance_cursor(
    key: str,
    *,
    next_page: int | None = None,
    next_cursor: str | None = None,
    last_cc_index: str | None = None,
    discovered_delta: int = 0,
    path: Path = CHECKPOINT_PATH,
    shard_file: Path | None = None,
    bootstrap_remote: bool = False,
) -> dict:
    data = load_checkpoints(path=path, bootstrap_remote=bootstrap_remote)
    prev = data["cursors"].get(key, {})
    prev_total = int(prev.get("total_discovered_cumulative", 0))
    prev_page = int(prev.get("last_page", 1))

    updated = {
        "last_page": int(next_page) if next_page is not None else prev_page + 1,
        "next_cursor": next_cursor if next_cursor is not None else prev.get("next_cursor"),
        "last_cc_index": last_cc_index if last_cc_index is not None else prev.get("last_cc_index"),
        "last_run_utc": _utc_now(),
        "total_discovered_cumulative": prev_total + max(0, int(discovered_delta)),
    }
    data["cursors"][key] = updated
    save_checkpoints(data, path=path)

    if shard_file is not None:
        shard_file.parent.mkdir(parents=True, exist_ok=True)
        shard_file.write_text(json.dumps({key: updated}, indent=2), encoding="utf-8")
    return updated


def merge_shard_checkpoints(
    shard_dir: Path = SHARD_STATE_DIR,
    master_path: Path = CHECKPOINT_PATH,
) -> dict:
    master = load_checkpoints(path=master_path, bootstrap_remote=True)
    if not shard_dir.exists():
        save_checkpoints(master, path=master_path)
        return master

    merged_keys = 0
    for f in sorted(shard_dir.rglob("*.json")):
        try:
            payload = json.loads(f.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                continue
            src_cursors = payload.get("cursors", payload)
            for key, entry in src_cursors.items():
                if not isinstance(entry, dict) or "last_page" not in entry:
                    continue
                prev = master["cursors"].get(key, {})
                master["cursors"][key] = {
                    "last_page": int(entry.get("last_page", prev.get("last_page", 1))),
                    "next_cursor": entry.get("next_cursor") or prev.get("next_cursor"),
                    "last_cc_index": entry.get("last_cc_index") or prev.get("last_cc_index"),
                    "last_run_utc": entry.get("last_run_utc") or _utc_now(),
                    "total_discovered_cumulative": max(
                        int(prev.get("total_discovered_cumulative", 0)),
                        int(entry.get("total_discovered_cumulative", 0)),
                    ),
                }
                merged_keys += 1
        except Exception:
            continue

    save_checkpoints(master, path=master_path)
    print(f"[checkpoint-v9] Merged {merged_keys} shard cursor entries into {master_path}")
    return master


if __name__ == "__main__":
    merged = merge_shard_checkpoints()
    print(f"[checkpoint-v9] Active cursors: {len(merged.get('cursors', {}))}")
