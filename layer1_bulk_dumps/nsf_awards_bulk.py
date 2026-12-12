"""Layer 1: Pulls US National Science Foundation (NSF) Awards API ($0, no API key)."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://api.nsf.gov/services/v1/awards.json"
MAX_ROWS = int(os.getenv("NSF_MAX_ROWS", "2000"))


def fetch_nsf(max_rows: int = MAX_ROWS) -> list[dict]:
    records: list[dict] = []
    offset = 1
    while len(records) < max_rows:
        params = {
            "dateStart": "01/01/2025",
            "offset": offset,
            "rpp": 25,
            "printFields": "id,title,awardeeName,fundsObligatedAmt,expDate,awardeeCountryCode",
        }
        resp = requests.get(ENDPOINT, params=params, timeout=30)
        if resp.status_code != 200:
            break
        awards = resp.json().get("response", {}).get("award", [])
        if not awards:
            break

        for aw in awards:
            aid = aw.get("id", "")
            title = aw.get("title") or "NSF Research Award"
            org = aw.get("awardeeName") or "Research Institution"
            amt = aw.get("fundsObligatedAmt") or "0"
            exp = aw.get("expDate") or "Rolling"
            iso2 = aw.get("awardeeCountryCode") or "US"
            records.append(
                build_record(
                    source_id=f"NSF-{aid}",
                    title=f"{title} ({org})",
                    country="United States" if iso2 == "US" else iso2,
                    iso2=iso2[:2],
                    region="Americas" if iso2 == "US" else "Global",
                    track="research_funder_graph",
                    apply_with="Research Fellowship / PI Collaboration",
                    funding=f"NSF Award (${int(float(amt)):,})" if str(amt).replace(".", "").isdigit() else "NSF Funded",
                    deadline=exp,
                    official_url=f"https://www.nsf.gov/awardsearch/showAward?AWD_ID={aid}",
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Verify",
                    source_trust=100,
                )
            )
            if len(records) >= max_rows:
                break

        offset += len(awards)
        if len(awards) < 25:
            break
    return records


if __name__ == "__main__":
    rows = fetch_nsf()
    write_ndjson("layer1_nsf_awards.ndjson", rows)
