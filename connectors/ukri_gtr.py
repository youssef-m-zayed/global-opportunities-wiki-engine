"""UKRI Gateway to Research (GtR) REST API connector — $0, no API key required."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://gtr.ukri.org/gtr/api/projects"
MAX_PAGES = int(os.getenv("UKRI_MAX_PAGES", "5"))


def fetch_ukri_projects(max_pages: int = MAX_PAGES) -> list[dict]:
    records: list[dict] = []
    headers = {"Accept": "application/vnd.rcuk.gtr.json-v7"}

    for page in range(1, max_pages + 1):
        resp = requests.get(ENDPOINT, params={"p": page, "s": 100}, headers=headers, timeout=30)
        resp.raise_for_status()
        projects = resp.json().get("project", [])
        if not projects:
            break

        for proj in projects:
            pid = proj.get("id", "")
            title = proj.get("title") or "UKRI Research Project"
            grant_cat = proj.get("grantCategory") or "Research Grant"
            url = f"https://gtr.ukri.org/projects?ref={proj.get('identifiers', {}).get('identifier', [{}])[0].get('value', pid)}"
            records.append(
                build_record(
                    source_id=f"UKRI-{pid[:12]}",
                    title=title,
                    country="United Kingdom",
                    iso2="GB",
                    region="Europe",
                    track="research_funder_graph",
                    apply_with="Research Collaboration / Fellowship",
                    funding=grant_cat,
                    deadline="Reference / Rolling",
                    official_url=url,
                    ielts_req="Varies",
                    fee_usd=0.0,
                    egypt_eligible="Verify",
                    source_trust=95,
                )
            )

    return records


if __name__ == "__main__":
    rows = fetch_ukri_projects()
    write_ndjson("ukri_gtr.ndjson", rows)
