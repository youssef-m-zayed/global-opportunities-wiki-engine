"""Moat 1 (v13): Wikipedia-Style Immutable Revision & Diff Engine ($0)."""
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
import duckdb
import requests

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
PREV_LIVE_PARQUET = Path(os.getenv("PREV_LIVE_PARQUET_PATH", "data/previous/live_opportunities.parquet"))
ARCHIVE_DIR = Path(os.getenv("ARCHIVE_DIR", "data/archive"))
PREV_DIR = Path(os.getenv("PREV_DATA_DIR", "data/previous"))
API_V1_DIR = Path(os.getenv("API_V1_DIR", "docs/api/v1"))

REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
HF_DATASET_REPO = os.getenv("HF_DATASET_REPO", "").strip()
V9_RELEASE_TAG = os.getenv("V9_RELEASE_TAG", "latest-planetary-v9")

TRACKED_REVISION_FIELDS = ("deadline", "funding_type", "fee_usd", "ielts_req", "gpa_heavy", "official_url", "status")


def compute_revision_hash(row: dict) -> str:
    payload = "|".join(str(row.get(f) or "") for f in TRACKED_REVISION_FIELDS)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def _predict_open_month(deadline_str: str, deadline_iso: str | None) -> int | None:
    target = str(deadline_iso or "") or str(deadline_str or "")
    m_iso = re.search(r"(?:19|20)\d{2}-(\d{2})-\d{2}", target)
    if m_iso:
        dl_m = int(m_iso.group(1))
        if 1 <= dl_m <= 12:
            return ((dl_m - 4) % 12) + 1
    low = (deadline_str or "").lower()
    months = {
        "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
        "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
    }
    for k, m in months.items():
        if k in low:
            return ((m - 4) % 12) + 1
    m_num = re.search(r"month\s*(\d{1,2})", low)
    if m_num and 1 <= int(m_num.group(1)) <= 12:
        return ((int(m_num.group(1)) - 4) % 12) + 1
    return None


def _bootstrap_prev_revisions(dest: Path) -> Path | None:
    if dest.exists() and dest.stat().st_size > 200:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    urls = []
    if HF_DATASET_REPO:
        urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/archive/opportunity_revisions.parquet")
    urls.append(f"https://github.com/{REPO}/releases/download/{V9_RELEASE_TAG}/opportunity_revisions.parquet")
    for u in urls:
        try:
            r = requests.get(u, timeout=25)
            if r.status_code == 200 and len(r.content) > 200:
                dest.write_bytes(r.content)
                return dest
        except Exception:
            continue
    return None


def diff_snapshots(curr_rows: list[dict], prev_rows: list[dict], now_iso: str | None = None) -> list[dict]:
    """Compare current vs previous records on TRACKED_REVISION_FIELDS and return immutable diff rows."""
    ts = now_iso or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    prev_by_key = {r["dedup_key"]: r for r in prev_rows if r.get("dedup_key")}
    diffs: list[dict] = []

    for cur in curr_rows:
        dkey = cur.get("dedup_key")
        if not dkey:
            continue
        prev = prev_by_key.get(dkey)
        if not prev:
            continue

        h_cur = compute_revision_hash(cur)
        h_prev = compute_revision_hash(prev)
        if h_cur == h_prev:
            continue

        changed_fields: list[str] = []
        old_vals: dict = {}
        new_vals: dict = {}
        for f in TRACKED_REVISION_FIELDS:
            v_old = "" if prev.get(f) is None else str(prev.get(f))
            v_new = "" if cur.get(f) is None else str(cur.get(f))
            if v_old != v_new:
                changed_fields.append(f)
                old_vals[f] = v_old
                new_vals[f] = v_new

        if not changed_fields:
            continue

        pred_m = _predict_open_month(str(cur.get("deadline") or ""), str(cur.get("deadline_iso") or "") or None)
        stability = max(20, min(100, 95 - len(changed_fields) * 12 + (5 if cur.get("provenance_tier") == "TIER_1_OFFICIAL" else 0)))
        rev_id = hashlib.sha256(f"{dkey}|{h_cur}|{ts[:13]}".encode("utf-8")).hexdigest()[:24]
        diffs.append({
            "revision_id": rev_id,
            "dedup_key": dkey,
            "opportunity_name": cur.get("opportunity_name") or "",
            "source_provider": cur.get("source_provider") or "",
            "content_hash": h_cur,
            "prev_content_hash": h_prev,
            "changed_fields": json.dumps(changed_fields),
            "old_values": json.dumps(old_vals, ensure_ascii=False, default=str),
            "new_values": json.dumps(new_vals, ensure_ascii=False, default=str),
            "predicted_next_open_month": pred_m,
            "cycle_stability_score": stability,
            "official_url": cur.get("official_url") or "",
            "detected_at": ts,
        })
    return diffs


def build_revisions(
    live_pq: Path = LIVE_V6_PARQUET,
    prev_pq: Path = PREV_LIVE_PARQUET,
    archive_dir: Path = ARCHIVE_DIR,
    api_dir: Path = API_V1_DIR,
) -> dict:
    archive_dir.mkdir(parents=True, exist_ok=True)
    api_dir.mkdir(parents=True, exist_ok=True)
    rev_pq = archive_dir / "opportunity_revisions.parquet"
    prev_rev = _bootstrap_prev_revisions(PREV_DIR / "opportunity_revisions.parquet")
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    con = duckdb.connect()
    sel_cols = ", ".join(("dedup_key", "opportunity_name", "source_provider", "deadline", "deadline_iso", *TRACKED_REVISION_FIELDS[1:]))

    curr_rows: list[dict] = []
    prev_rows: list[dict] = []
    cols = ["dedup_key", "opportunity_name", "source_provider", "deadline", "deadline_iso", "funding_type", "fee_usd", "ielts_req", "gpa_heavy", "official_url", "status"]
    if live_pq.exists():
        sel_live = [c if c != "deadline_iso" else "CAST(deadline_iso AS VARCHAR) AS deadline_iso" for c in cols]
        for r in con.execute(f"SELECT {', '.join(sel_live)} FROM read_parquet('{live_pq.as_posix()}')").fetchall():
            curr_rows.append(dict(zip(cols, r)))
    if prev_pq.exists():
        sel_prev = [c if c != "deadline_iso" else "CAST(deadline_iso AS VARCHAR) AS deadline_iso" for c in cols]
        for r in con.execute(f"SELECT {', '.join(sel_prev)} FROM read_parquet('{prev_pq.as_posix()}')").fetchall():
            prev_rows.append(dict(zip(cols, r)))

    new_diffs = diff_snapshots(curr_rows, prev_rows, now_iso=now_iso)

    existing_revs: list[dict] = []
    rev_cols = [
        "revision_id", "dedup_key", "opportunity_name", "source_provider",
        "content_hash", "prev_content_hash", "changed_fields", "old_values",
        "new_values", "predicted_next_open_month", "cycle_stability_score",
        "official_url", "detected_at",
    ]
    if prev_rev and prev_rev.exists():
        try:
            sel_rev = [c if c != "detected_at" else "CAST(detected_at AS VARCHAR) AS detected_at" for c in rev_cols]
            for r in con.execute(f"SELECT {', '.join(sel_rev)} FROM read_parquet('{prev_rev.as_posix()}')").fetchall():
                existing_revs.append(dict(zip(rev_cols, r)))
        except Exception:
            pass

    merged_by_id: dict[str, dict] = {r["revision_id"]: r for r in existing_revs}
    for d in new_diffs:
        merged_by_id[d["revision_id"]] = d
    all_revs = list(merged_by_id.values())
    all_revs.sort(key=lambda x: str(x.get("detected_at") or ""), reverse=True)

    ndjson_tmp = archive_dir / "_revisions_tmp.ndjson"
    if all_revs:
        with ndjson_tmp.open("w", encoding="utf-8") as fh:
            for item in all_revs:
                fh.write(json.dumps(item, ensure_ascii=False, default=str) + "\n")
        con.execute(
            f"COPY (SELECT * FROM read_json_auto('{ndjson_tmp.as_posix()}', ignore_errors=true, auto_detect=true)) TO '{rev_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        ndjson_tmp.unlink(missing_ok=True)
    else:
        con.execute(
            f"""
            COPY (
                SELECT '' AS revision_id, '' AS dedup_key, '' AS opportunity_name, '' AS source_provider,
                       '' AS content_hash, '' AS prev_content_hash, '[]' AS changed_fields,
                       '{{}}' AS old_values, '{{}}' AS new_values, CAST(NULL AS INTEGER) AS predicted_next_open_month,
                       100 AS cycle_stability_score, '' AS official_url, '{now_iso}' AS detected_at
                WHERE 1=0
            ) TO '{rev_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

    latest_json = {
        "updated_at_utc": now_iso,
        "new_diffs_this_run": len(new_diffs),
        "total_immutable_revisions": len(all_revs),
        "latest_revisions": all_revs[:100],
    }
    (api_dir / "revisions_latest.json").write_text(json.dumps(latest_json, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(f"[revisions-v13] new_diffs={len(new_diffs)}, total_revisions={len(all_revs)} -> {rev_pq}")
    return latest_json


if __name__ == "__main__":
    build_revisions()
