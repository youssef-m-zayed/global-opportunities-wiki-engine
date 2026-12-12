"""IATI Datastore API v3 connector (1M+ global aid, development & grant activities) — $0."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://api.iatistandard.org/datastore/activity/select"
MAX_ROWS = int(os.getenv("IATI_MAX_ROWS", "500"))
API_KEY = os.getenv("IATI_SUBSCRIPTION_KEY", "")


def fetch_iati_activities(max_rows: int = MAX_ROWS) -> list[dict]:
    if not API_KEY:
        print("[INFO] IATI_SUBSCRIPTION_KEY not set — skipping IATI (get free key at developer.iatistandard.org).")
        return []

    records: list[dict] = []
    headers = {"Ocp-Apim-Subscription-Key": API_KEY}
    params = {
        "q": "activity_status_code:2",
        "rows": min(500, max_rows),
        "wt": "json",
        "fl": "iati_identifier,title_narrative,recipient_country_code,reporting_org_narrative,activity_date_iso_date",
    }
    resp = requests.get(ENDPOINT, params=params, headers=headers, timeout=30)
    resp.raise_for_status()
    docs = resp.json().get("response", {}).get("docs", [])

    for doc in docs:
        aid = doc.get("iati_identifier", "")
        titles = doc.get("title_narrative") or ["IATI International Aid Activity"]
        title = titles[0] if isinstance(titles, list) else str(titles)
        countries = doc.get("recipient_country_code") or ["XX"]
        iso2 = countries[0] if isinstance(countries, list) else str(countries)
        orgs = doc.get("reporting_org_narrative") or ["International Donor"]
        org = orgs[0] if isinstance(orgs, list) else str(orgs)
        url = f"https://d-portal.org/ctrack.html#view=act&aid={aid}"

        records.append(
            build_record(
                source_id=f"IATI-{aid[:24]}",
                title=title,
                country=iso2,
                iso2=iso2[:2],
                region="Global",
                track="funder_and_aid_graph",
                apply_with="NGO / Startup Partnership",
                funding=f"International Aid / Donor ({org})",
                deadline="Active / Multi-Year",
                official_url=url,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Yes" if iso2.upper() == "EG" else "Verify",
                description=org,
                source_trust=95,
            )
        )

    return records


if __name__ == "__main__":
    rows = fetch_iati_activities()
    write_ndjson("iati_datastore.ndjson", rows)
