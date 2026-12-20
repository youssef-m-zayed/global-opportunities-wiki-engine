"""Layer 4B (v12): 195-Country Sovereign ccTLD Common Crawl Discovery Swarm ($0)."""
import hashlib
import json
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer2_planetary_crawler.common_crawl_cdx_harvester import get_recent_cdx_indices
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

COUNTRY_TLDS_JSON = Path(os.getenv("COUNTRY_TLDS_195_JSON", "seeds/country_tlds_195.json"))
COUNTRIES_PER_RUN = int(os.getenv("SOVEREIGN_COUNTRIES_PER_RUN", "12"))
CDX_LIMIT_PER_PATTERN = int(os.getenv("SOVEREIGN_CDX_LIMIT", "35"))
SHARD_INDEX = int(os.getenv("SHARD_INDEX", "0"))
SHARD_TOTAL = max(1, int(os.getenv("SHARD_TOTAL", "1")))

MULTILINGUAL_PATH_SLUGS = (
    "*scholarship*",
    "*fellowship*",
    "*bursar*",
    "*financial-aid*",
    "*funding*",
    "*grants*",
    "*stipend*",
    "*bourse*",
    "*beca*",
)


def load_country_tlds(path: Path = COUNTRY_TLDS_JSON) -> list[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list) or not data:
        raise ValueError(f"Invalid country_tlds_195 JSON: {path}")
    return data


def select_country_batch(countries: list[dict], cursor_idx: int, batch_size: int = COUNTRIES_PER_RUN) -> tuple[list[dict], int]:
    total = len(countries)
    if total == 0:
        return [], 0
    start = cursor_idx % total
    batch = [countries[(start + i) % total] for i in range(min(batch_size, total))]
    next_idx = (start + len(batch)) % total
    return batch, next_idx


def run() -> list[dict]:
    all_countries = load_country_tlds()
    countries = [c for idx, c in enumerate(all_countries) if idx % SHARD_TOTAL == SHARD_INDEX]
    c_key = f"country_sovereign_195_s{SHARD_INDEX}"
    cur = get_cursor(c_key, default_page=0)
    batch, next_idx = select_country_batch(countries, int(cur.get("last_page", 0)), COUNTRIES_PER_RUN)

    try:
        indices = get_recent_cdx_indices(limit=2)
    except Exception:
        indices = []

    if not indices:
        write_ndjson(f"country_sovereign_swarm_s{SHARD_INDEX}.ndjson", [])
        return []

    cc_col = indices[int(cur.get("last_page", 0)) % len(indices)]
    cdx_api = cc_col["cdx-api"]
    cc_id = cc_col["id"]

    records: list[dict] = []
    for c_meta in batch:
        iso2 = c_meta["iso2"]
        cname = c_meta["country"]
        region = c_meta["region"]
        tlds = c_meta.get("tlds") or []
        if not tlds:
            continue
        for primary_tld in [t.lstrip(".") for t in tlds[:2] if t]:
            for slug_pat in MULTILINGUAL_PATH_SLUGS:
                cdx_pattern = f"*.{primary_tld}/{slug_pat}"
                try:
                    r = requests.get(
                        cdx_api,
                        params={"url": cdx_pattern, "output": "json", "filter": "status:200", "limit": CDX_LIMIT_PER_PATTERN},
                        timeout=18,
                    )
                    if r.status_code != 200:
                        continue
                    for line in r.text.splitlines():
                        if not line.strip():
                            continue
                        try:
                            meta = json.loads(line)
                        except Exception:
                            continue
                        page_url = (meta.get("url") or "").strip()
                        if not page_url:
                            continue
                        slug = page_url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").title()
                        title = f"{cname}: {slug[:90] or 'National Scholarship & Grant Portal'}"
                        url_hash = hashlib.sha256(page_url.encode("utf-8", errors="ignore")).hexdigest()[:12]
                        rec = build_record(
                            source_id=f"SOV-{iso2}-{url_hash}",
                            title=title,
                            country=cname,
                            iso2=iso2,
                            region=region,
                            track="degree_scholarship" if ("scholar" in page_url.lower() or "bourse" in page_url.lower() or "beca" in page_url.lower() or "bursar" in page_url.lower()) else "research_grant",
                            apply_with=f"{cname} Official Academic/Gov Portal",
                            funding="Institutional / Sovereign Funding (Check Portal)",
                            deadline="Check Portal",
                            official_url=page_url,
                            ielts_req="Varies",
                            fee_usd=0.0,
                            egypt_eligible="Yes" if iso2 == "EG" else "Verify",
                            description=f"Sovereign discovery in {cname} ({iso2}) via {primary_tld} ({cc_id}).",
                            source_trust=92,
                        )
                        rec["source_provider"] = "country_sovereign_195"
                        rec["provenance_tier"] = "TIER_1_OFFICIAL"
                        rec["discovery_source"] = page_url
                        records.append(enrich_record(rec))
                except Exception:
                    continue

    shard_file = Path(SHARD_STATE_DIR) / f"country_sovereign_swarm_s{SHARD_INDEX}.json"
    advance_cursor(c_key, next_page=next_idx, last_cc_index=cc_id, discovered_delta=len(records), shard_file=shard_file)
    write_ndjson(f"country_sovereign_swarm_s{SHARD_INDEX}.ndjson", records)
    print(f"[sovereign-195] shard={SHARD_INDEX}/{SHARD_TOTAL} countries={[c['iso2'] for c in batch]} next_idx={next_idx} records={len(records)}")
    return records


if __name__ == "__main__":
    run()
