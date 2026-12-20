"""Moat v16C: Crossref Open Funder Registry Harvester (45,761+ verified global funders) — stateful ($0, no key)."""
import os
import time
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.crossref.org/funders"
MAX_ROWS = int(os.getenv("CROSSREF_MAX_ROWS", "500"))
MAILTO = os.getenv("OPENALEX_MAILTO", "youssef.m-zayed@users.noreply.github.com")

COUNTRY_TO_ISO2 = {
    "united states": "US",
    "united kingdom": "GB",
    "germany": "DE",
    "france": "FR",
    "canada": "CA",
    "australia": "AU",
    "japan": "JP",
    "china": "CN",
    "india": "IN",
    "egypt": "EG",
    "saudi arabia": "SA",
    "united arab emirates": "AE",
    "qatar": "QA",
    "netherlands": "NL",
    "switzerland": "CH",
    "sweden": "SE",
    "italy": "IT",
    "spain": "ES",
    "south korea": "KR",
    "brazil": "BR",
    "south africa": "ZA",
    "turkey": "TR",
    "poland": "PL",
    "austria": "AT",
    "belgium": "BE",
    "norway": "NO",
    "denmark": "DK",
    "finland": "FI",
    "ireland": "IE",
    "singapore": "SG",
    "malaysia": "MY",
    "nigeria": "NG",
    "kenya": "KE",
    "morocco": "MA",
    "tunisia": "TN",
    "jordan": "JO",
}


def parse_crossref_funder(item: dict) -> dict | None:
    fid = str(item.get("id") or "").strip()
    name = str(item.get("name") or "").strip()
    if not fid or not name:
        return None
    location = str(item.get("location") or "Global").strip()
    iso2 = COUNTRY_TO_ISO2.get(location.lower(), "XX")
    uri = str(item.get("uri") or f"https://doi.org/10.13039/{fid}").strip()
    alt_names = item.get("alt-names") or []
    desc = f"{name} ({location})" + (f" · Also: {', '.join(str(a) for a in alt_names[:3])}" if alt_names else "")

    rec = build_record(
        source_id=f"CRF-{fid}",
        title=name[:220],
        country=location,
        iso2=iso2,
        region="MENA" if iso2 == "EG" else "Global",
        track="funder_and_aid_graph",
        apply_with="Official Funder Registry / Direct Grants Portal",
        funding=f"Verified Crossref Open Funder (DOI 10.13039/{fid})",
        deadline="Ongoing / Check Portal",
        official_url=uri,
        ielts_req="No",
        fee_usd=0.0,
        egypt_eligible="Yes" if iso2 == "EG" else "Verify",
        description=desc[:300],
        source_trust=98,
    )
    rec["source_provider"] = "crossref_funders"
    rec["provenance_tier"] = "TIER_1_OFFICIAL"
    rec["discovery_source"] = uri
    return rec


def fetch_crossref_funders(max_rows: int = MAX_ROWS) -> list[dict]:
    c_key = "crossref_funders_v16"
    cur = get_cursor(c_key, default_page=0)
    offset = max(0, int(cur.get("last_page", 0)))
    records: list[dict] = []
    page_size = min(200, max_rows)
    headers = {"User-Agent": f"GlobalOpportunitiesWiki/16.0 (mailto:{MAILTO})"}

    while len(records) < max_rows:
        try:
            r = requests.get(
                ENDPOINT,
                params={"rows": min(page_size, max_rows - len(records)), "offset": offset, "mailto": MAILTO},
                headers=headers,
                timeout=25,
            )
            if r.status_code != 200:
                print(f"[crossref-v16] HTTP {r.status_code} at offset {offset}; keeping {len(records)} rows.")
                break
            msg = r.json().get("message") or {}
            items = msg.get("items") or []
            total = int(msg.get("total-results") or 0)
        except Exception as exc:
            print(f"[crossref-v16] Error at offset {offset} ({exc}); keeping {len(records)} rows.")
            break

        if not items:
            offset = 0
            break
        for it in items:
            rec = parse_crossref_funder(it)
            if rec:
                records.append(rec)
        offset += len(items)
        if len(items) < min(page_size, max_rows - len(records) + len(items)) or (total and offset >= total):
            if total and offset >= total:
                offset = 0
            break
        time.sleep(0.2)

    advance_cursor(
        c_key,
        next_page=offset,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "crossref_funders.json",
    )
    print(f"[crossref-v16] rows={len(records)}, next_offset={offset}")
    return records


if __name__ == "__main__":
    write_ndjson("crossref_funders.ndjson", fetch_crossref_funders())
