"""EU Funding & Tenders Portal (SEDIA API — 4.3M+ calls/grants/tenders) — v15 stateful page cursor ($0)."""
import os
import time
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.tech.ec.europa.eu/search-api/prod/rest/search"
MAX_PAGES = int(os.getenv("EU_TENDERS_MAX_PAGES", "25"))


def fetch_eu_calls(max_pages: int = MAX_PAGES) -> list[dict]:
    c_key = "eu_funding_tenders_v15"
    cur = get_cursor(c_key, default_page=1)
    start_page = max(1, int(cur.get("last_page", 1)))
    if start_page > 1000:
        start_page = 1

    records: list[dict] = []
    next_page = start_page
    for page in range(start_page, start_page + max_pages):
        params = {
            "apiKey": "SEDIA",
            "text": "***",
            "pageSize": 100,
            "pageNumber": page,
        }
        try:
            resp = requests.post(
                ENDPOINT,
                params=params,
                headers={"User-Agent": "GlobalOpportunitiesWiki/15.0"},
                timeout=30,
            )
            if resp.status_code in (429, 500, 502, 503, 504):
                print(f"[eu_tenders-v15] HTTP {resp.status_code} at page {page}; keeping {len(records)} rows.")
                break
            resp.raise_for_status()
            results = resp.json().get("results", [])
        except Exception as exc:
            print(f"[eu_tenders-v15] Stopped at page {page} ({exc}); keeping {len(records)} rows.")
            break

        if not results:
            next_page = 1
            break

        for item in results:
            md = item.get("metadata") or {}
            ref = item.get("reference") or (md.get("identifier") or [""])[0]
            title = (md.get("title") or [item.get("summary") or "EU Funding Call"])[0]
            deadlines = md.get("deadlineDate") or ["Rolling"]
            status = (md.get("status") or [""])[0]
            prog = (md.get("frameworkProgramme") or ["EU Programme"])[0]
            url = item.get("url") or f"https://ec.europa.eu/info/funding-tenders/opportunities/portal/screen/opportunities/topic-details/{ref}"
            records.append(
                build_record(
                    source_id=f"EU-SEDIA-{str(ref)[:32]}",
                    title=str(title)[:240],
                    country="European Union",
                    iso2="EU",
                    region="Europe",
                    track="eu_grant_erasmus_horizon",
                    apply_with="EU Funding & Tenders Portal",
                    funding=f"{prog} ({status})".strip(),
                    deadline=str(deadlines[0])[:10],
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Verify",
                    description=str(item.get("summary") or "")[:300],
                    source_trust=99,
                )
            )
        next_page = page + 1
        time.sleep(0.25)

    advance_cursor(
        c_key,
        next_page=next_page,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "eu_funding_tenders.json",
    )
    print(f"[eu_tenders-v15] rows={len(records)}, next_page={next_page}")
    return records


if __name__ == "__main__":
    write_ndjson("eu_funding_tenders.ndjson", fetch_eu_calls())
