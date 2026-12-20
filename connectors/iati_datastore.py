"""IATI Datastore API v3 + Zero-Auth D-Portal Mirror (1M+ global aid, donor & grant activities) — v15 stateful ($0)."""
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.iatistandard.org/datastore/activity/select"
DPORTAL_ENDPOINT = "https://d-portal.org/q.json"
MAX_ROWS = int(os.getenv("IATI_MAX_ROWS", "500"))
API_KEY = os.getenv("IATI_SUBSCRIPTION_KEY", "").strip()


def parse_dportal_rows(rows: list[dict]) -> list[dict]:
    records: list[dict] = []
    for doc in rows or []:
        aid = str(doc.get("aid") or "").strip()
        title = str(doc.get("title") or "").strip()
        if not aid or not title:
            continue
        org = str(doc.get("reporting") or "International Donor").strip()
        funder_ref = str(doc.get("funder_ref") or "XX").upper()[:2]
        iso2 = funder_ref if len(funder_ref) == 2 and funder_ref.isalpha() else "XX"
        desc = str(doc.get("description") or org)[:280]
        commit = doc.get("commitment") or doc.get("spend") or 0
        url = f"https://d-portal.org/ctrack.html#view=act&aid={aid}"
        funding_txt = f"IATI Aid ({org})" + (f" · ${int(float(commit)):,}" if commit and float(commit) > 0 else "")

        records.append(
            build_record(
                source_id=f"IATI-{aid[:28]}",
                title=title[:220],
                country=iso2 if iso2 != "XX" else "Global",
                iso2=iso2,
                region="Global",
                track="funder_and_aid_graph",
                apply_with="NGO / Research / Startup Partnership",
                funding=funding_txt,
                deadline="Active / Multi-Year",
                official_url=url,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Yes" if iso2 == "EG" or "egypt" in desc.lower() or "egypt" in title.lower() else "Verify",
                description=desc,
                source_trust=95,
            )
        )
    return records


def fetch_iati_activities(max_rows: int = MAX_ROWS) -> list[dict]:
    c_key = "iati_dportal_v15"
    cur = get_cursor(c_key, default_page=0)
    offset = max(0, int(cur.get("last_page", 0)))
    records: list[dict] = []

    if API_KEY:
        try:
            headers = {"Ocp-Apim-Subscription-Key": API_KEY}
            params = {
                "q": "activity_status_code:2",
                "start": offset,
                "rows": min(500, max_rows),
                "wt": "json",
                "fl": "iati_identifier,title_narrative,recipient_country_code,reporting_org_narrative,activity_date_iso_date",
            }
            resp = requests.get(ENDPOINT, params=params, headers=headers, timeout=30)
            resp.raise_for_status()
            docs = resp.json().get("response", {}).get("docs", [])
            for doc in docs:
                aid = str(doc.get("iati_identifier", "")).strip()
                if not aid:
                    continue
                titles = doc.get("title_narrative") or ["IATI International Aid Activity"]
                title = titles[0] if isinstance(titles, list) else str(titles)
                countries = doc.get("recipient_country_code") or ["XX"]
                iso2 = str(countries[0] if isinstance(countries, list) else countries)[:2].upper()
                orgs = doc.get("reporting_org_narrative") or ["International Donor"]
                org = orgs[0] if isinstance(orgs, list) else str(orgs)
                records.append(
                    build_record(
                        source_id=f"IATI-{aid[:28]}",
                        title=title[:220],
                        country=iso2,
                        iso2=iso2,
                        region="Global",
                        track="funder_and_aid_graph",
                        apply_with="NGO / Startup Partnership",
                        funding=f"International Aid / Donor ({org})",
                        deadline="Active / Multi-Year",
                        official_url=f"https://d-portal.org/ctrack.html#view=act&aid={aid}",
                        ielts_req="No",
                        fee_usd=0.0,
                        egypt_eligible="Yes" if iso2 == "EG" else "Verify",
                        description=org,
                        source_trust=95,
                    )
                )
        except Exception as exc:
            print(f"[iati-v15] Official API failed ({exc}); falling back to zero-auth D-Portal.")

    if not records:
        try:
            page_size = min(200, max_rows)
            while len(records) < max_rows:
                r = requests.get(
                    DPORTAL_ENDPOINT,
                    params={"from": "act", "limit": page_size, "offset": offset},
                    headers={"User-Agent": "GlobalOpportunitiesWiki/15.0"},
                    timeout=30,
                )
                if r.status_code != 200:
                    print(f"[iati-v15] D-Portal HTTP {r.status_code} at offset {offset}.")
                    break
                rows = r.json().get("rows") or []
                batch = parse_dportal_rows(rows)
                if not batch:
                    offset = 0
                    break
                records.extend(batch)
                offset += len(rows)
                if len(rows) < page_size:
                    offset = 0
                    break
        except Exception as exc:
            print(f"[iati-v15] D-Portal error: {exc}")

    if offset > 50000:
        offset = 0
    advance_cursor(
        c_key,
        next_page=offset,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "iati_datastore.json",
    )
    print(f"[iati-v15] rows={len(records)}, next_offset={offset}")
    return records


if __name__ == "__main__":
    write_ndjson("iati_datastore.ndjson", fetch_iati_activities())
