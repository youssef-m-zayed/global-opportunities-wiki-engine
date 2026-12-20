"""EU CORDIS Open Data connector (25K+ Horizon Europe research projects & consortia) — v15 stateful ($0, no key)."""
import os
import time
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://cordis.europa.eu/search/en"
MAX_ROWS = int(os.getenv("CORDIS_MAX_ROWS", "500"))


def parse_cordis_hits(payload: dict) -> tuple[list[dict], int]:
    """Parse real CORDIS JSON format (content.hits[].source) with legacy payload.hits.hit fallback."""
    content = payload.get("content") or {}
    total = int(((content.get("header") or {}).get("total")) or 0)
    raw_hits = content.get("hits")
    if not isinstance(raw_hits, list):
        raw_hits = (payload.get("payload") or {}).get("hits", {}).get("hit", []) or []

    parsed: list[dict] = []
    for hit in raw_hits:
        proj = hit.get("source") or hit.get("project") or {}
        pid = str(proj.get("id") or proj.get("rcn") or "").strip()
        title = str(proj.get("title") or proj.get("acronym") or "").strip()
        if not pid or not title:
            continue
        end_date = str(proj.get("endDate") or "Rolling")[:10]
        acronym = str(proj.get("acronym") or "").strip()
        teaser = str(proj.get("teaser") or proj.get("objective") or "")[:280]
        url = f"https://cordis.europa.eu/project/id/{pid}"
        display_title = f"{acronym}: {title}" if acronym and acronym.lower() not in title.lower() else title

        parsed.append(
            build_record(
                source_id=f"CORDIS-{pid}",
                title=display_title[:240],
                country="European Union",
                iso2="EU",
                region="Europe",
                track="research_funder_graph",
                apply_with="Research Partner / Horizon Consortium",
                funding="Horizon Europe Grant",
                deadline=end_date,
                official_url=url,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Yes",
                description=teaser,
                source_trust=100,
            )
        )
    return parsed, total


def fetch_cordis(max_rows: int = MAX_ROWS) -> list[dict]:
    c_key = "cordis_eu_v15"
    cur = get_cursor(c_key, default_page=1)
    page = max(1, int(cur.get("last_page", 1)))
    records: list[dict] = []
    page_size = 100
    headers = {"User-Agent": "GlobalOpportunitiesWiki/15.0"}

    while len(records) < max_rows:
        params = {
            "q": "contenttype='project' AND frameworkProgramme='HORIZON'",
            "p": page,
            "num": min(page_size, max_rows - len(records)),
            "srt": "Relevance:decreasing",
            "format": "json",
        }
        try:
            resp = requests.get(ENDPOINT, params=params, headers=headers, timeout=30)
            if resp.status_code != 200:
                print(f"[cordis-v15] HTTP {resp.status_code} at page {page}; keeping {len(records)} rows.")
                break
            batch, total = parse_cordis_hits(resp.json())
        except Exception as exc:
            print(f"[cordis-v15] Stopped at page {page} ({exc}); keeping {len(records)} rows.")
            break

        if not batch:
            page = 1
            break
        records.extend(batch)
        page += 1
        if total and (page - 1) * page_size >= total:
            page = 1
            break
        time.sleep(0.25)

    advance_cursor(
        c_key,
        next_page=page,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "cordis_eu.json",
    )
    print(f"[cordis-v15] rows={len(records)}, next_page={page}")
    return records


if __name__ == "__main__":
    write_ndjson("cordis_eu.ndjson", fetch_cordis())
