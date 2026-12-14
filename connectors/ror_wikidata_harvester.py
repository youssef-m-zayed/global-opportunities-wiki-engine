"""Layer 4A (v12): ROR API v2 + Wikidata SPARQL Global Scholarship & University Harvester ($0)."""
import json
import os
from pathlib import Path
from urllib.parse import urlparse
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ROR_PAGES_PER_RUN = int(os.getenv("ROR_PAGES_PER_RUN", "15"))
WIKIDATA_BATCH_LIMIT = int(os.getenv("WIKIDATA_SPARQL_LIMIT", "180"))
PROBE_UNI_SCHOLARSHIP_PATHS = int(os.getenv("ROR_PROBE_PATHS", "15"))

UNDERREPRESENTED_COUNTRIES = [
    "EG", "NG", "KE", "GH", "ZA", "MA", "TN", "JO", "LB", "ET", "RW", "SN",
    "BR", "AR", "CO", "CL", "PE", "MX", "PL", "RO", "UA", "CZ", "HU", "RS",
    "KZ", "UZ", "ID", "MY", "VN", "TH", "PH", "BD", "PK", "LK", "NP", "FJ",
]


def parse_ror_items(items: list[dict]) -> list[dict]:
    records: list[dict] = []
    for org in items or []:
        ror_id = (org.get("id") or "").rsplit("/", 1)[-1]
        names = org.get("names") or []
        disp = ""
        for n in names:
            if "ror_display" in (n.get("types") or []):
                disp = n.get("value", "")
                break
        if not disp and names:
            disp = names[0].get("value", "")

        links = org.get("links") or []
        website = ""
        for lk in links:
            if lk.get("type") == "website" and lk.get("value"):
                website = lk["value"].strip()
                break
        if not disp or not website:
            continue

        locs = org.get("locations") or []
        geo = (locs[0].get("geonames_details") or {}) if locs else {}
        iso2 = (geo.get("country_code") or "XX").upper()[:2]
        country = geo.get("country_name") or "Global"
        types = org.get("types") or []
        is_edu = "education" in types

        cat_l1 = "scholarships" if is_edu else "grants_funding"
        title = f"{disp} — {'International Scholarships & Financial Aid' if is_edu else 'Research Funding & Fellowships'}"
        rec = build_record(
            source_id=f"ROR-{ror_id or abs(hash(website)) % 10**9}",
            title=title,
            country=country,
            iso2=iso2,
            region="Global",
            track="degree_scholarship" if is_edu else "research_grant",
            apply_with=disp,
            funding="University / Institutional Aid & Fellowships",
            deadline="Annual / Check Portal",
            official_url=website,
            ielts_req="Varies",
            fee_usd=0.0,
            egypt_eligible="Yes" if iso2 == "EG" else "Verify",
            description=f"{disp} ({', '.join(types)}) verified via Research Organization Registry ({country}).",
            source_trust=95,
        )
        rec["source_provider"] = "ror_registry"
        rec["category_l1"] = cat_l1
        rec["provenance_tier"] = "TIER_1_OFFICIAL"
        rec["discovery_source"] = f"https://ror.org/{ror_id}" if ror_id else website
        records.append(enrich_record(rec))
    return records


def fetch_ror_records(cursor: dict) -> tuple[list[dict], int]:
    start_page = max(1, int(cursor.get("last_page", 1)))
    out: list[dict] = []
    headers = {"User-Agent": "GlobalOpportunitiesWikiBot/12.0"}

    # 1. Targeted underrepresented country rotation
    target_iso = UNDERREPRESENTED_COUNTRIES[(start_page - 1) % len(UNDERREPRESENTED_COUNTRIES)]
    try:
        r_iso = requests.get(
            "https://api.ror.org/v2/organizations",
            params={"query.advanced": f"locations.geonames_details.country_code:{target_iso} AND types:education", "page": 1},
            headers=headers,
            timeout=15,
        )
        if r_iso.status_code == 200:
            out.extend(parse_ror_items(r_iso.json().get("items") or []))
    except Exception:
        pass

    # 2. Global paginated cursor walk across ROR pages
    pages_walked = 0
    for offset in range(ROR_PAGES_PER_RUN):
        p = ((start_page - 1 + offset) % 2500) + 1
        try:
            r = requests.get(
                "https://api.ror.org/v2/organizations",
                params={"filter": "types:education", "page": p},
                headers=headers,
                timeout=15,
            )
            if r.status_code != 200:
                break
            items = r.json().get("items") or []
            if not items:
                break
            out.extend(parse_ror_items(items))
            pages_walked += 1
        except Exception:
            break

    # Optional fast check for direct /scholarships path on first N universities
    probed = 0
    for rec in out:
        if probed >= PROBE_UNI_SCHOLARSHIP_PATHS:
            break
        u = rec.get("official_url", "").rstrip("/")
        if not u:
            continue
        probed += 1
        try:
            rp = requests.head(f"{u}/scholarships", timeout=4, allow_redirects=True, headers=headers)
            if rp.status_code == 200:
                rec["official_url"] = rp.url or f"{u}/scholarships"
        except Exception:
            pass

    return out, start_page + max(1, pages_walked)


def fetch_wikidata_sparql_records(cursor: dict) -> tuple[list[dict], int]:
    offset = max(0, int(cursor.get("last_page", 0)))
    query = f"""
    SELECT ?item ?itemLabel ?site ?countryLabel ?iso2 WHERE {{
      VALUES ?cls {{ wd:Q134574 wd:Q1434974 wd:Q618779 wd:Q230788 }}
      ?item wdt:P31 ?cls ;
            wdt:P856 ?site .
      OPTIONAL {{ ?item wdt:P17 ?country . ?country wdt:P297 ?iso2 . }}
      SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
    }}
    LIMIT {WIKIDATA_BATCH_LIMIT}
    OFFSET {offset}
    """
    records: list[dict] = []
    try:
        r = requests.get(
            "https://query.wikidata.org/sparql",
            params={"query": query, "format": "json"},
            headers={"User-Agent": "GlobalOpportunitiesWikiBot/12.0", "Accept": "application/sparql-results+json"},
            timeout=25,
        )
        if r.status_code != 200:
            return records, offset
        bindings = r.json().get("results", {}).get("bindings") or []
        for b in bindings:
            title = (b.get("itemLabel") or {}).get("value", "").strip()
            site = (b.get("site") or {}).get("value", "").strip()
            qid = ((b.get("item") or {}).get("value") or "").rsplit("/", 1)[-1]
            country = (b.get("countryLabel") or {}).get("value", "Global")
            iso2 = ((b.get("iso2") or {}).get("value") or "XX").upper()[:2]
            if not title or not site or title.startswith("Q"):
                continue
            rec = build_record(
                source_id=f"WD-{qid or abs(hash(site)) % 10**9}",
                title=title,
                country=country,
                iso2=iso2,
                region="Global",
                track="degree_scholarship" if "scholar" in title.lower() else "fellowship",
                apply_with=urlparse(site).netloc or "Official Website",
                funding="See Official Wikidata Program Page",
                deadline="Annual / Check Portal",
                official_url=site,
                ielts_req="Varies",
                fee_usd=0.0,
                egypt_eligible="Yes" if iso2 == "EG" else "Verify",
                description=f"{title} ({country}, Wikidata {qid})",
                source_trust=96,
            )
            rec["source_provider"] = "wikidata_sparql"
            rec["provenance_tier"] = "TIER_1_OFFICIAL"
            rec["discovery_source"] = f"https://www.wikidata.org/wiki/{qid}" if qid else site
            records.append(enrich_record(rec))
    except Exception:
        pass
    next_off = 0 if len(records) < max(10, WIKIDATA_BATCH_LIMIT // 3) else offset + WIKIDATA_BATCH_LIMIT
    return records, next_off


def run() -> list[dict]:
    shard_file = Path(SHARD_STATE_DIR) / "ror_wikidata_harvester.json"
    ror_cur = get_cursor("ror_api_v2", default_page=1)
    wd_cur = get_cursor("wikidata_sparql", default_page=0)

    ror_recs, next_ror_page = fetch_ror_records(ror_cur)
    wd_recs, next_wd_off = fetch_wikidata_sparql_records(wd_cur)
    all_recs = ror_recs + wd_recs

    advance_cursor("ror_api_v2", next_page=next_ror_page, discovered_delta=len(ror_recs), shard_file=shard_file)
    advance_cursor("wikidata_sparql", next_page=next_wd_off, discovered_delta=len(wd_recs), shard_file=shard_file)

    write_ndjson("ror_wikidata_harvester.ndjson", all_recs)
    print(f"[ror-wikidata-v12] ror={len(ror_recs)} (next_page={next_ror_page}), wikidata={len(wd_recs)} (next_offset={next_wd_off})")
    return all_recs


if __name__ == "__main__":
    run()
