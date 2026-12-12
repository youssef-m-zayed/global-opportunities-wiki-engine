"""NIH RePORTER API v2 connector (Millions of biomedical research grants/labs) — $0, no API key."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://api.reporter.nih.gov/v2/projects/search"
MAX_ROWS = int(os.getenv("NIH_MAX_ROWS", "500"))


def fetch_nih_projects(max_rows: int = MAX_ROWS) -> list[dict]:
    records: list[dict] = []
    offset = 0
    page_size = min(100, max_rows)

    while len(records) < max_rows:
        body = {
            "criteria": {"fiscal_years": [2026, 2027]},
            "offset": offset,
            "limit": page_size,
            "sort_field": "award_notice_date",
            "sort_order": "desc",
        }
        resp = requests.post(ENDPOINT, json=body, timeout=30)
        resp.raise_for_status()
        results = resp.json().get("results", [])
        if not results:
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
        if len(results) < page_size:
            break

    return records


if __name__ == "__main__":
    rows = fetch_nih_projects()
    write_ndjson("nih_reporter.ndjson", rows)
