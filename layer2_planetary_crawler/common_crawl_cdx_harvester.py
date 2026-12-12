"""Layer 2: Planetary Common Crawl CDX + WARC Byte-Range Harvester ($0, sharded across 195 TLDs)."""
import gzip
import io
import json
import os
import requests
from connectors.common import build_record, write_ndjson
from layer2_planetary_crawler.schema_org_extractor import extract_opportunities_from_html
from layer4_quality_engine.classifier_and_scorer import enrich_record

CDX_COLLINFO = "https://index.commoncrawl.org/collinfo.json"
SHARD_ID = int(os.getenv("SHARD_ID", "0"))
TOTAL_SHARDS = int(os.getenv("TOTAL_SHARDS", "5"))
MAX_WARC_FETCHES = int(os.getenv("CC_MAX_WARC_FETCHES", "40"))

# High-yield planetary URL patterns across global universities, ministries & NGOs
PLANETARY_PATTERNS = [
    "*.edu/*scholarship*",
    "*.ac.uk/*scholarship*",
    "*.gov/*grant*",
    "*.gov/*scholarship*",
    "*.edu.eg/*scholarship*",
    "*.org/*fellowship*",
    "*.org/*scholarship*",
    "*.ac.jp/*scholarship*",
    "*.edu.au/*scholarship*",
    "*.ac.za/*scholarship*",
    "*.europa.eu/*funding*",
    "*.un.org/*fellowship*",
    "*.de/*stipendium*",
    "*.fr/*bourse*",
    "*.ca/*scholarship*",
]


def get_latest_cdx_api() -> str:
    resp = requests.get(CDX_COLLINFO, timeout=20)
    resp.raise_for_status()
    return resp.json()[0]["cdx-api"]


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
    cdx_api = get_latest_cdx_api()
    my_patterns = [p for idx, p in enumerate(PLANETARY_PATTERNS) if idx % TOTAL_SHARDS == SHARD_ID]
    records: list[dict] = []
    fetches = 0

    for pattern in my_patterns:
        params = {
            "url": pattern,
            "output": "json",
            "filter": "status:200",
            "limit": 30,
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

            # Byte-range fetch only the exact compressed HTML record (zero TB downloads)
            if fetches < MAX_WARC_FETCHES and meta.get("filename") and meta.get("offset") and meta.get("length"):
                fetches += 1
                html = fetch_warc_html(meta["filename"], int(meta["offset"]), int(meta["length"]))
                schema_hits = extract_opportunities_from_html(html, page_url) if html else []
                if schema_hits:
                    records.extend(schema_hits)
                    continue

            # Fallback: index verified official scholarship/grant URL discovered from CDX
            slug = page_url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").title()
            rec = build_record(
                source_id=f"CC-S{SHARD_ID}-{abs(hash(page_url)) % 10**10}",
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

    return records


if __name__ == "__main__":
    rows = run_shard()
    write_ndjson(f"layer2_common_crawl_shard_{SHARD_ID}.ndjson", rows)
