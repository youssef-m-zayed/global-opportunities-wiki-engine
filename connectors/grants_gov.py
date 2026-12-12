"""Grants.gov REST API (v1 search2) connector — $0, no API key required for public search."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://api.grants.gov/v1/api/search2"
MAX_ROWS = int(os.getenv("GRANTS_GOV_MAX_ROWS", "500"))


def fetch_grants(max_rows: int = MAX_ROWS) -> list[dict]:
    records: list[dict] = []
    start = 0
    page_size = min(100, max_rows)

    while len(records) < max_rows:
        payload = {
            "oppStatuses": "posted|forecasted",
            "rows": page_size,
            "startRecordNum": start,
        }
        resp = requests.post(ENDPOINT, json=payload, timeout=30)
        resp.raise_for_status()
        data = resp.json().get("data", {})
        hits = data.get("oppHits", [])
        if not hits:
            break

        for hit in hits:
            opp_id = hit.get("id", "")
            title = hit.get("title", "Untitled Federal Grant")
            close_date = hit.get("closeDate") or "Rolling"
            agency = hit.get("agencyName") or "US Federal Agency"
            url = f"https://www.grants.gov/search-results-detail/{opp_id}" if opp_id else "https://www.grants.gov/"
            records.append(
                build_record(
                    source_id=f"GRANTSGOV-{opp_id}",
                    title=title,
                    country="United States",
                    iso2="US",
                    region="Americas",
                    track="government_grant",
                    apply_with="Organization / Research Proposal",
                    funding="Federal Grant",
                    deadline=str(close_date),
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Verify",
                    description=agency,
                    source_trust=100,
                )
            )
            if len(records) >= max_rows:
                break

        start += len(hits)
        if len(hits) < page_size:
            break

    return records


if __name__ == "__main__":
    rows = fetch_grants()
    write_ndjson("grants_gov.ndjson", rows)
