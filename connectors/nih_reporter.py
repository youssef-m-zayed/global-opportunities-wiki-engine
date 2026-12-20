"""NIH RePORTER API v2 connector (151K+ active biomedical grants/labs) — v15 stateful offset cursor ($0, no key)."""
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.reporter.nih.gov/v2/projects/search"
MAX_ROWS = int(os.getenv("NIH_MAX_ROWS", "2500"))


def fetch_nih_projects(max_rows: int = MAX_ROWS) -> list[dict]:
    c_key = "nih_reporter_v15"
    cur = get_cursor(c_key, default_page=0)
    offset = max(0, int(cur.get("last_page", 0)))
    records: list[dict] = []
    page_size = min(100, max_rows)

    while len(records) < max_rows:
        body = {
            "criteria": {"fiscal_years": [2025, 2026, 2027]},
            "offset": offset,
            "limit": page_size,
            "sort_field": "award_notice_date",
            "sort_order": "desc",
        }
        try:
            resp = requests.post(ENDPOINT, json=body, timeout=30)
            if resp.status_code != 200:
                print(f"[nih-v15] HTTP {resp.status_code} at offset {offset}; keeping {len(records)} rows.")
                break
            payload = resp.json()
        except Exception as exc:
            print(f"[nih-v15] Error at offset {offset} ({exc}); keeping {len(records)} rows.")
            break

        results = payload.get("results", [])
        total = int(((payload.get("meta") or {}).get("total")) or 0)
        if not results:
            offset = 0
            break

        for proj in results:
            appl_id = proj.get("appl_id", "")
            title = proj.get("project_title") or "NIH Biomedical Project"
            org = (proj.get("organization") or {}).get("org_name", "Research Institution")
            org_country = (proj.get("organization") or {}).get("org_country", "UNITED STATES")
            end_date = (proj.get("project_end_date") or "Rolling")[:10]
            award_amt = proj.get("award_amount") or 0
            url = proj.get("project_detail_url") or f"https://reporter.nih.gov/project-details/{appl_id}"

            records.append(
                build_record(
                    source_id=f"NIH-{appl_id}",
                    title=f"{title} ({org})",
                    country=org_country.title(),
                    iso2="US" if "united states" in org_country.lower() else "XX",
                    region="Americas" if "united states" in org_country.lower() else "Global",
                    track="research_funder_graph",
                    apply_with="Cold Email PI / Research Fellowship",
                    funding=f"NIH Grant (${int(award_amt):,})" if award_amt else "NIH Funded Lab",
                    deadline=end_date,
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Verify",
                    description=org,
                    source_trust=100,
                )
            )
            if len(records) >= max_rows:
                break

        offset += len(results)
        if len(results) < page_size or (total and offset >= total):
            offset = 0
            break

    advance_cursor(
        c_key,
        next_page=offset,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "nih_reporter.json",
    )
    print(f"[nih-v15] rows={len(records)}, next_offset={offset}")
    return records


if __name__ == "__main__":
    write_ndjson("nih_reporter.ndjson", fetch_nih_projects())
