"""Moat 2A (v13): Sharded OpenAlex Planetary Funders & Awards Harvester (CC0, $0)."""
import os
import time
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record, is_clinical_trial_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

MAILTO = os.getenv("OPENALEX_MAILTO", "youssef.m-zayed@users.noreply.github.com")
API_KEY = os.getenv("OPENALEX_API_KEY", "").strip()
FUNDERS_PER_RUN = int(os.getenv("OPENALEX_FUNDERS_PER_RUN", "1000"))
AWARDS_PER_RUN = int(os.getenv("OPENALEX_AWARDS_PER_RUN", "600"))


def parse_openalex_funder(item: dict) -> dict | None:
    oid = (item.get("id") or "").rsplit("/", 1)[-1]
    name = (item.get("display_name") or "").strip()
    iso2 = (item.get("country_code") or "XX").upper()[:2]
    homepage = (item.get("homepage_url") or item.get("id") or "").strip()
    if not name or not homepage:
        return None
    grants_cnt = int(item.get("grants_count") or item.get("works_count") or 0)
    rec = build_record(
        source_id=f"OA-FND-{oid}",
        title=name,
        country=iso2,
        iso2=iso2,
        region="Global",
        track="funder_and_aid_graph",
        apply_with="Direct Funder Portal",
        funding=f"Verified OpenAlex Funder ({grants_cnt:,} grants/works)",
        deadline="Ongoing / Check Portal",
        official_url=homepage,
        ielts_req="Varies",
        fee_usd=0.0,
        egypt_eligible="Yes" if iso2 == "EG" else "Verify",
        description=f"{name} global research & scholarship funder ({iso2})",
        source_trust=98,
    )
    rec["source_provider"] = "openalex_funders"
    rec["provenance_tier"] = "TIER_1_OFFICIAL"
    rec["discovery_source"] = item.get("id") or homepage
    return enrich_record(rec)


def parse_openalex_award(item: dict) -> dict | None:
    aid = (item.get("id") or "").rsplit("/", 1)[-1]
    title = (item.get("display_name") or item.get("title") or "").strip()
    funder_name = ((item.get("funder") or {}).get("display_name") or "Global Funder").strip()
    url = (item.get("landing_page_url") or item.get("id") or "").strip()
    if not title or not url:
        return None
    if is_clinical_trial_record(title, "", url, "openalex_awards", ""):
        return None
    amount = item.get("amount") or 0
    currency = item.get("currency") or "USD"
    end_date = item.get("end_date") or "Check Portal"
    funder_country = ((item.get("funder") or {}).get("country_code") or "XX").upper()[:2]
    rec = build_record(
        source_id=f"OA-AWD-{aid}",
        title=title[:160],
        country=funder_country,
        iso2=funder_country,
        region="Global",
        track="research_grant",
        apply_with=funder_name,
        funding=f"{currency} {int(float(amount)):,} ({funder_name})" if amount else f"Award via {funder_name}",
        deadline=str(end_date),
        official_url=url,
        ielts_req="No",
        fee_usd=0.0,
        egypt_eligible="Yes" if funder_country == "EG" else "Verify",
        description=f"{title} funded by {funder_name}",
        source_trust=97,
    )
    rec["source_provider"] = "openalex_awards"
    rec["provenance_tier"] = "TIER_1_OFFICIAL"
    rec["discovery_source"] = item.get("id") or url
    return enrich_record(rec)


def _walk_openalex(endpoint: str, parser_fn, cursor_key: str, max_rows: int, shard_file: Path) -> list[dict]:
    cur_state = get_cursor(cursor_key, default_page=1)
    cursor = cur_state.get("next_cursor") or "*"
    records: list[dict] = []
    headers = {"User-Agent": f"GlobalOpportunitiesWiki/13.0 (mailto:{MAILTO})"}

    while len(records) < max_rows and cursor:
        params = {"per-page": 200, "cursor": cursor, "mailto": MAILTO}
        if API_KEY:
            params["api_key"] = API_KEY
        try:
            r = requests.get(f"https://api.openalex.org/{endpoint}", params=params, headers=headers, timeout=20)
            if r.status_code != 200:
                break
            payload = r.json()
            results = payload.get("results") or []
            if not results:
                cursor = "*"
                break
            for item in results:
                rec = parser_fn(item)
                if rec:
                    records.append(rec)
                if len(records) >= max_rows:
                    break
            cursor = (payload.get("meta") or {}).get("next_cursor") or "*"
            time.sleep(0.15)
        except Exception:
            break

    advance_cursor(
        cursor_key,
        next_page=int(cur_state.get("last_page", 1)) + 1,
        next_cursor=cursor,
        discovered_delta=len(records),
        shard_file=shard_file,
    )
    return records


def run() -> list[dict]:
    shard_file = Path(SHARD_STATE_DIR) / "openalex_planetary_awards.json"
    funders = _walk_openalex("funders", parse_openalex_funder, "openalex_funders_v13", FUNDERS_PER_RUN, shard_file)
    awards = _walk_openalex("awards", parse_openalex_award, "openalex_awards_v13", AWARDS_PER_RUN, shard_file)
    combined = funders + awards
    write_ndjson("openalex_planetary_awards.ndjson", combined)
    print(f"[openalex-v13] funders={len(funders)}, awards={len(awards)}, total={len(combined)}")
    return combined


if __name__ == "__main__":
    run()
