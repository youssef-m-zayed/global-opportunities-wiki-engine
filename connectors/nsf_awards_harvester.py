"""Moat 2B (v13): Stateful NSF Fellowships & International STEM Awards Harvester ($0, no API key)."""
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.nsf.gov/services/v1/awards.json"
MAX_ROWS = int(os.getenv("NSF_HARVESTER_MAX_ROWS", "1000"))


def parse_nsf_award(aw: dict) -> dict | None:
    aid = str(aw.get("id") or "").strip()
    title = (aw.get("title") or "").strip()
    if not aid or not title:
        return None
    org = (aw.get("awardeeName") or "NSF Host Institution").strip()
    amt = str(aw.get("fundsObligatedAmt") or "0").strip()
    exp = (aw.get("expDate") or "Rolling").strip()
    iso2 = (aw.get("awardeeCountryCode") or "US").upper()[:2]
    prog = (aw.get("fundProgramName") or "").lower()

    is_fellowship = any(k in f"{title} {prog}".lower() for k in ("fellowship", "graduate research", "grfp", "international", "exchange", "scholarship"))
    is_domestic_only = (iso2 == "US") and ("graduate research fellowship" in title.lower() or "grfp" in prog) and ("international" not in title.lower())

    rec = build_record(
        source_id=f"NSF-{aid}",
        title=f"{title[:130]} ({org[:40]})",
        country="United States" if iso2 == "US" else iso2,
        iso2=iso2,
        region="Americas" if iso2 == "US" else "Global",
        track="fellowship" if is_fellowship else "research_grant",
        apply_with=f"NSF ({org})",
        funding=f"NSF Award (${int(float(amt)):,})" if amt.replace(".", "", 1).isdigit() else "NSF Funded",
        deadline=exp,
        official_url=f"https://www.nsf.gov/awardsearch/showAward?AWD_ID={aid}",
        ielts_req="No",
        fee_usd=0.0,
        egypt_eligible="No" if is_domestic_only else ("Yes" if iso2 == "EG" else "Verify"),
        description=f"{title} — Program: {aw.get('fundProgramName', 'NSF')}. Host: {org}. {'US citizens only' if is_domestic_only else ''}",
        source_trust=100,
    )
    rec["source_provider"] = "nsf_awards"
    rec["provenance_tier"] = "TIER_1_OFFICIAL"
    rec["discovery_source"] = rec["official_url"]
    if is_domestic_only:
        rec["restricted_domestic"] = True
    return enrich_record(rec)


def run(max_rows: int = MAX_ROWS) -> list[dict]:
    c_key = "nsf_awards_offset_v13"
    cur = get_cursor(c_key, default_page=1)
    offset = max(1, int(cur.get("last_page", 1)))
    if offset > 250000:
        offset = 1

    records: list[dict] = []
    while len(records) < max_rows:
        try:
            resp = requests.get(
                ENDPOINT,
                params={
                    "dateStart": "01/01/2025",
                    "offset": offset,
                    "rpp": 25,
                    "printFields": "id,title,awardeeName,fundsObligatedAmt,expDate,awardeeCountryCode,fundProgramName",
                },
                timeout=20,
            )
            if resp.status_code != 200:
                break
            awards = (resp.json().get("response") or {}).get("award") or []
            if not awards:
                offset = 1
                break
            for aw in awards:
                rec = parse_nsf_award(aw)
                if rec:
                    records.append(rec)
                if len(records) >= max_rows:
                    break
            offset += len(awards)
            if len(awards) < 25:
                offset = 1
                break
        except Exception:
            break

    shard_file = Path(SHARD_STATE_DIR) / "nsf_awards_harvester.json"
    advance_cursor(c_key, next_page=offset, discovered_delta=len(records), shard_file=shard_file)
    write_ndjson("nsf_awards_harvester.ndjson", records)
    print(f"[nsf-v13] records={len(records)}, next_offset={offset}")
    return records


if __name__ == "__main__":
    run()
