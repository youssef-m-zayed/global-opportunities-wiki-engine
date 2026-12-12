"""EU CORDIS Open Data connector (Horizon Europe research projects & consortia) — $0, no key."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://cordis.europa.eu/search/en"
MAX_ROWS = int(os.getenv("CORDIS_MAX_ROWS", "200"))


def fetch_cordis(max_rows: int = MAX_ROWS) -> list[dict]:
    records: list[dict] = []
    params = {
        "q": "contenttype='project' AND frameworkProgramme='HORIZON'",
        "p": 1,
        "num": min(100, max_rows),
        "srt": "Relevance:decreasing",
        "format": "json",
    }
    resp = requests.get(ENDPOINT, params=params, timeout=30)
    if resp.status_code != 200:
        print(f"[WARN] CORDIS returned HTTP {resp.status_code}; skipping this run.")
        return []

    hits = resp.json().get("payload", {}).get("hits", {}).get("hit", [])
    for hit in hits:
        proj = hit.get("project") or {}
        pid = proj.get("id", "")
        title = proj.get("title") or proj.get("acronym") or "Horizon Europe Project"
        end_date = proj.get("endDate") or "Rolling"
        url = f"https://cordis.europa.eu/project/id/{pid}" if pid else "https://cordis.europa.eu/projects"

        records.append(
            build_record(
                source_id=f"CORDIS-{pid}",
                title=title,
                country="European Union",
                iso2="EU",
                region="Europe",
                track="research_funder_graph",
                apply_with="Research Partner / Horizon Consortium",
                funding="Horizon Europe Grant",
                deadline=str(end_date)[:10],
                official_url=url,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Yes",
                source_trust=100,
            )
        )

    return records


if __name__ == "__main__":
    rows = fetch_cordis()
    write_ndjson("cordis_eu.ndjson", rows)
