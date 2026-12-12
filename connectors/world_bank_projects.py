"""World Bank Open Projects & Development Grants API — 20,000+ Global Projects ($0, no key)."""
import os
import time
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://search.worldbank.org/api/v2/projects"
MAX_ROWS = int(os.getenv("WORLDBANK_MAX_ROWS", "15000"))


def fetch_world_bank(max_rows: int = MAX_ROWS) -> list[dict]:
    records: list[dict] = []
    offset = 0
    page_size = 500

    while len(records) < max_rows:
        params = {
            "format": "json",
            "rows": min(page_size, max_rows - len(records)),
            "os": offset,
            "fl": "id,project_name,countryname,countrycode,regionname,totalamt,closingdate,url,status,sector1",
        }
        try:
            resp = requests.get(ENDPOINT, params=params, timeout=30)
            if resp.status_code in (429, 500, 502, 503, 504):
                print(f"[world_bank] HTTP {resp.status_code} at offset {offset}; keeping {len(records)} rows.")
                break
            resp.raise_for_status()
            projects = resp.json().get("projects") or {}
        except Exception as exc:
            print(f"[world_bank] Stopped at offset {offset} ({exc}); keeping {len(records)} rows.")
            break

        if not projects:
            break

        batch = 0
        for pid, item in projects.items():
            if not isinstance(item, dict):
                continue
            batch += 1
            title = item.get("project_name") or f"World Bank Project {pid}"
            country = item.get("countryname") or "Global"
            if isinstance(country, list):
                country = country[0] if country else "Global"
            iso2 = item.get("countrycode") or "XX"
            if isinstance(iso2, list):
                iso2 = iso2[0] if iso2 else "XX"
            amt = item.get("totalamt") or "Varies"
            closing = str(item.get("closingdate") or "Rolling")[:10]
            url = item.get("url") or f"https://projects.worldbank.org/en/projects-operations/project-detail/{pid}"
            records.append(
                build_record(
                    source_id=f"WB-{pid}",
                    title=str(title)[:240],
                    country=str(country),
                    iso2=str(iso2)[:2].upper(),
                    region=str(item.get("regionname") or "Global"),
                    track="funder_and_aid_graph",
                    apply_with="World Bank Procurement / Partner Portal",
                    funding=f"World Bank (${amt})" if amt != "Varies" else "World Bank Funded",
                    deadline=closing,
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if str(iso2).upper() == "EG" else "Verify",
                    source_trust=98,
                )
            )
        if batch < page_size:
            break
        offset += batch
        time.sleep(0.25)

    return records


if __name__ == "__main__":
    write_ndjson("world_bank_projects.ndjson", fetch_world_bank())
