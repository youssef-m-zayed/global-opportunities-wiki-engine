"""Layer 2 (v9): Stateful Planetary Common Crawl CDX + WARC Byte-Range Harvester ($0)."""
import gzip
import io
import json
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer2_planetary_crawler.schema_org_extractor import extract_opportunities_from_html
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

CDX_COLLINFO = "https://index.commoncrawl.org/collinfo.json"
SHARD_ID = int(os.getenv("SHARD_ID", "0"))
TOTAL_SHARDS = int(os.getenv("TOTAL_SHARDS", "5"))
MAX_WARC_FETCHES = int(os.getenv("CC_MAX_WARC_FETCHES", "60"))

# High-yield planetary URL patterns targeting .edu, .ac.uk, .europa.eu, .gov, .org
PLANETARY_PATTERNS = [
    "*.edu/*scholarship*",
    "*.edu/*fellowship*",
    "*.edu/*postdoc*",
    "*.edu/*summer-school*",
    "*.ac.uk/*scholarship*",
    "*.ac.uk/*bursary*",
    "*.ac.uk/*phd*",
    "*.europa.eu/*funding*",
    "*.europa.eu/*fellowship*",
    "*.gov/*grant*",
    "*.gov/*scholarship*",
    "*.gov/*internship*",
    "*.org/*fellowship*",
    "*.org/*scholarship*",
    "*.org/*grant*",
    "*.edu.eg/*scholarship*",
    "*.ac.jp/*scholarship*",
    "*.edu.au/*scholarship*",
    "*.ac.za/*scholarship*",
    "*.un.org/*fellowship*",
    "*.de/*stipendium*",
    "*.fr/*bourse*",
    "*.ca/*scholarship*",
]


def get_recent_cdx_indices(limit: int = 4) -> list[dict]:
    resp = requests.get(CDX_COLLINFO, timeout=20)
    resp.raise_for_status()
    return resp.json()[:limit]


def select_index_and_page(indices: list[dict], cursor: dict, max_pages_per_index: int = 8) -> tuple[dict, int, int]:
    if not indices:
        raise ValueError("No Common Crawl CDX indices available")
    last_idx_id = cursor.get("last_cc_index")
    last_page = max(0, int(cursor.get("last_page", 0)))

    idx_pos = 0
    if last_idx_id:
        for i, col in enumerate(indices):
            if col.get("id") == last_idx_id:
                idx_pos = i
                break

    page_to_fetch = last_page
    if page_to_fetch >= max_pages_per_index:
        idx_pos = (idx_pos + 1) % len(indices)
        page_to_fetch = 0

    next_page = page_to_fetch + 1
    return indices[idx_pos], page_to_fetch, next_page


def fetch_warc_html(filename: str, offset: int, length: int) -> str:
    url = f"https://data.commoncrawl.org/{filename}"
    headers = {"Range": f"bytes={offset}-{offset + length - 1}"}
    r = requests.get(url, headers=headers, timeout=25)
    if r.status_code not in (200, 206):
        return ""
    try:
        raw = gzip.GzipFile(fileobj=io.BytesIO(r.content)).read().decode("utf-8", errors="ignore")
        parts = raw.split("\r\n\r\n", 2)
        return parts[2] if len(parts) >= 3 else raw
    except Exception:
        return ""


def run_shard() -> list[dict]:
    cursor_key = f"common_crawl_shard_{SHARD_ID}"
    cursor = get_cursor(cursor_key, default_page=0)
    indices = get_recent_cdx_indices(limit=4)
    chosen_col, page_num, next_page = select_index_and_page(indices, cursor)
    cdx_api = chosen_col["cdx-api"]
    cc_index_id = chosen_col["id"]

    my_patterns = [p for idx, p in enumerate(PLANETARY_PATTERNS) if idx % TOTAL_SHARDS == SHARD_ID]
    records: list[dict] = []
    fetches = 0

    for pattern in my_patterns:
        params = {
            "url": pattern,
            "output": "json",
            "filter": "status:200",
            "page": page_num,
            "pageSize": 50,
            "limit": 50,
        }
        try:
            r = requests.get(cdx_api, params=params, timeout=30)
            if r.status_code != 200:
                continue
        except Exception:
            continue

        for line in r.text.splitlines():
            if not line.strip():
                continue
            try:
                meta = json.loads(line)
            except Exception:
                continue

            page_url = meta.get("url", "")
            if not page_url:
                continue

            if fetches < MAX_WARC_FETCHES and meta.get("filename") and meta.get("offset") and meta.get("length"):
                fetches += 1
                html = fetch_warc_html(meta["filename"], int(meta["offset"]), int(meta["length"]))
                schema_hits = extract_opportunities_from_html(html, page_url) if html else []
                if schema_hits:
                    records.extend(schema_hits)
                    continue

            slug = page_url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").title()
            rec = build_record(
                source_id=f"CC-{cc_index_id}-S{SHARD_ID}-{abs(hash(page_url)) % 10**10}",
                title=f"{slug[:80]} ({meta.get('urlkey', '').split(')')[0]})",
                country="Global",
                iso2="XX",
                region="Global",
                track="web_crawl",
                apply_with="See Official Page",
                funding="See Official Page",
                deadline="Check Portal",
                official_url=page_url,
                source_trust=80,
            )
            records.append(enrich_record(rec))

    shard_file = Path(SHARD_STATE_DIR) / f"cc_shard_{SHARD_ID}.json"
    advance_cursor(
        cursor_key,
        next_page=next_page,
        last_cc_index=cc_index_id,
        discovered_delta=len(records),
        shard_file=shard_file,
    )
    print(f"[cc-v9] shard={SHARD_ID} index={cc_index_id} page={page_num}->{next_page} records={len(records)}")
    return records


if __name__ == "__main__":
    rows = run_shard()
    write_ndjson(f"layer2_common_crawl_shard_{SHARD_ID}.ndjson", rows)
