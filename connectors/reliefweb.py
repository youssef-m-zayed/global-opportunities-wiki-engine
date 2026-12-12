"""ReliefWeb API v2 connector (UN / Humanitarian Jobs & Trainings) — $0."""
import os
import requests
from connectors.common import build_record, write_ndjson

APPNAME = os.getenv("RELIEFWEB_APPNAME", "youssef-global-opportunities-wiki")
MAX_PER_TYPE = int(os.getenv("RELIEFWEB_MAX_ROWS", "250"))


def fetch_resource(resource: str, track_name: str, max_rows: int = MAX_PER_TYPE) -> list[dict]:
    url = f"https://api.reliefweb.int/v2/{resource}"
    records: list[dict] = []
    offset = 0
    limit = min(100, max_rows)

    while len(records) < max_rows:
        params = {
            "appname": APPNAME,
            "limit": limit,
            "offset": offset,
            "preset": "latest",
        }
        resp = requests.get(url, params=params, timeout=30)
        resp.raise_for_status()
        items = resp.json().get("data", [])
        if not items:
            break

        for item in items:
            item_id = item.get("id", "")
            fields = item.get("fields", {})
            title = fields.get("title") or "ReliefWeb Opportunity"
            item_url = fields.get("url") or f"https://reliefweb.int/{resource}/{item_id}"
            countries = fields.get("country") or []
            country_name = countries[0].get("name", "Global") if countries else "Global"
            iso3_or_2 = countries[0].get("iso3", "XX") if countries else "XX"
            closing = (fields.get("date") or {}).get("closing") or "Rolling"
            records.append(
                build_record(
                    source_id=f"RW-{resource[:3].upper()}-{item_id}",
                    title=title,
                    country=country_name,
                    iso2=iso3_or_2[:2],
                    region="Global",
                    track=track_name,
                    apply_with="CV / Application",
                    funding="Paid / Funded UN-NGO Role",
                    deadline=str(closing)[:10],
                    official_url=item_url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes",
                    source_trust=95,
                )
            )
            if len(records) >= max_rows:
                break

        offset += len(items)
        if len(items) < limit:
            break

    return records


if __name__ == "__main__":
    rows = fetch_resource("jobs", "humanitarian_job") + fetch_resource("training", "humanitarian_training")
    write_ndjson("reliefweb.ndjson", rows)
