"""Layer 1: Streams the official Grants.gov Daily XML Extract ZIP (100K+ grants, $0, no key)."""
import io
import os
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
import requests
from connectors.common import build_record, write_ndjson

MAX_RECORDS = int(os.getenv("GRANTS_XML_MAX_ROWS", "25000"))


def find_latest_zip_url() -> str | None:
    today = datetime.now(timezone.utc)
    for delta in range(0, 5):
        day = (today - timedelta(days=delta)).strftime("%Y%m%d")
        url = f"https://prod-grants-gov-chatbot.s3.amazonaws.com/extracts/GrantsDBExtract{day}v2.zip"
        try:
            r = requests.head(url, timeout=15)
            if r.status_code == 200:
                return url
        except Exception:
            continue
    return None


def parse_grants_xml_bulk(max_rows: int = MAX_RECORDS) -> list[dict]:
    zip_url = find_latest_zip_url()
    if not zip_url:
        print("[WARN] Could not locate recent Grants.gov XML zip; skipping.")
        return []

    print(f"[INFO] Downloading Grants.gov bulk extract: {zip_url}")
    resp = requests.get(zip_url, timeout=120)
    resp.raise_for_status()

    records: list[dict] = []
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        xml_names = [n for n in zf.namelist() if n.endswith(".xml")]
        if not xml_names:
            return []
        with zf.open(xml_names[0]) as xf:
            for event, elem in ET.iterparse(xf, events=("end",)):
                if elem.tag.endswith("OpportunitySynopsisDetail_1_0"):
                    opp_id = elem.findtext("{*}OpportunityID") or ""
                    title = elem.findtext("{*}OpportunityTitle") or "US Federal Grant"
                    agency = elem.findtext("{*}AgencyName") or "US Federal Agency"
                    close_raw = (elem.findtext("{*}CloseDate") or "Rolling").strip()
                    if len(close_raw) == 8 and close_raw.isdigit():
                        close_date = f"{close_raw[4:8]}-{close_raw[0:2]}-{close_raw[2:4]}"
                        try:
                            if datetime.strptime(close_date, "%Y-%m-%d").date() < datetime.now(timezone.utc).date():
                                elem.clear()
                                continue
                        except ValueError:
                            pass
                    else:
                        close_date = close_raw
                    records.append(
                        build_record(
                            source_id=f"GRANTSXML-{opp_id}",
                            title=title,
                            country="United States",
                            iso2="US",
                            region="Americas",
                            track="research_grant",
                            apply_with="Organization / Research Proposal",
                            funding=f"Federal Grant ({agency})",
                            deadline=close_date,
                            official_url=f"https://www.grants.gov/search-results-detail/{opp_id}",
                            ielts_req="No",
                            fee_usd=0.0,
                            egypt_eligible="Verify",
                            description=agency,
                            source_trust=100,
                        )
                    )
                    elem.clear()
                    if len(records) >= max_rows:
                        break
    return records


if __name__ == "__main__":
    rows = parse_grants_xml_bulk()
    write_ndjson("layer1_grants_gov_bulk.ndjson", rows)
