"""ReliefWeb connector (UN / Humanitarian Jobs & Trainings) — API v2 with open RSS fallback ($0)."""
import hashlib
import os
import xml.etree.ElementTree as ET
import requests
from connectors.common import build_record, write_ndjson

APPNAME = os.getenv("RELIEFWEB_APPNAME", "youssef-global-opportunities-wiki")
MAX_PER_TYPE = int(os.getenv("RELIEFWEB_MAX_ROWS", "250"))


def fetch_rss_fallback(resource: str, track_name: str, max_rows: int) -> list[dict]:
    rss_url = f"https://reliefweb.int/{resource}/rss.xml"
    records: list[dict] = []
    try:
        resp = requests.get(rss_url, headers={"User-Agent": "GlobalOpportunitiesWiki/4.1"}, timeout=30)
        resp.raise_for_status()
        root = ET.fromstring(resp.content)
        for item in root.findall(".//item")[:max_rows]:
            title = (item.findtext("title") or "ReliefWeb Opportunity").strip()
            link = (item.findtext("link") or f"https://reliefweb.int/{resource}").strip()
            desc = (item.findtext("description") or "").strip()[:300]
            sid = hashlib.sha1(link.encode("utf-8")).hexdigest()[:12]
            records.append(
                build_record(
                    source_id=f"RWRSS-{resource[:3].upper()}-{sid}",
                    title=title,
                    country="Global",
                    iso2="XX",
                    region="Global",
                    track=track_name,
                    apply_with="CV / Application",
                    funding="Paid / Funded UN-NGO Role",
                    deadline="Rolling",
                    official_url=link,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes",
                    description=desc,
                    source_trust=95,
                )
            )
        print(f"[reliefweb] RSS fallback fetched {len(records)} rows for {resource}.")
    except Exception as exc:
        print(f"[reliefweb] RSS fallback failed for {resource}: {exc}")
    return records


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
        try:
            resp = requests.get(url, params=params, timeout=30)
            if resp.status_code in (401, 403):
                print(f"[reliefweb] API v2 HTTP {resp.status_code} (unapproved appname) — switching to open RSS.")
                return fetch_rss_fallback(resource, track_name, max_rows)
            resp.raise_for_status()
            items = resp.json().get("data", [])
        except Exception as exc:
            print(f"[reliefweb] API error ({exc}) — switching to open RSS.")
            return records or fetch_rss_fallback(resource, track_name, max_rows)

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
