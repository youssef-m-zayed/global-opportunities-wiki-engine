"""Layer 1: Pulls Global Funders (30K+) & Institutions (110K+) from OpenAlex ($0, CC0)."""
import os
import time
import requests
from connectors.common import build_record, write_ndjson

MAILTO = os.getenv("OPENALEX_MAILTO", "youssef.m.zayed@users.noreply.github.com")
API_KEY = os.getenv("OPENALEX_API_KEY", "").strip()
MAX_FUNDERS = int(os.getenv("OPENALEX_MAX_FUNDERS", "5000"))
MAX_INSTITUTIONS = int(os.getenv("OPENALEX_MAX_INSTITUTIONS", "5000"))


def fetch_entity(entity: str, max_rows: int) -> list[dict]:
    records: list[dict] = []
    cursor = "*"
    url = f"https://api.openalex.org/{entity}"

    while len(records) < max_rows and cursor:
        params = {"per-page": 200, "cursor": cursor, "mailto": MAILTO}
        if API_KEY:
            params["api_key"] = API_KEY
        try:
            resp = requests.get(
                url,
                params=params,
                headers={"User-Agent": f"GlobalOpportunitiesWiki/4.1 (mailto:{MAILTO})"},
                timeout=30,
            )
            if resp.status_code in (401, 403, 429):
                print(f"[openalex] HTTP {resp.status_code} on {entity}; keeping {len(records)} fetched rows.")
                break
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            print(f"[openalex] Stopped on {entity} ({exc}); keeping {len(records)} fetched rows.")
            break

        results = payload.get("results", [])
        if not results:
            break

        for item in results:
            oid = (item.get("id") or "").rsplit("/", 1)[-1]
            name = item.get("display_name") or f"OpenAlex {entity}"
            iso2 = (item.get("country_code") or "XX").upper()
            homepage = item.get("homepage_url") or item.get("id") or "https://openalex.org/"
            grants_cnt = item.get("grants_count") or item.get("works_count") or 0
            records.append(
                build_record(
                    source_id=f"OA-{entity[:4].upper()}-{oid}",
                    title=name,
                    country=iso2,
                    iso2=iso2,
                    region="Global",
                    track="funder_and_aid_graph",
                    apply_with="Direct Funder / University Portal",
                    funding=f"Verified Global {entity[:-1].title()} ({grants_cnt:,} works/grants)",
                    deadline="Ongoing / Check Portal",
                    official_url=homepage,
                    ielts_req="Varies",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if iso2 == "EG" else "Verify",
                    source_trust=98,
                )
            )
            if len(records) >= max_rows:
                break

        cursor = (payload.get("meta") or {}).get("next_cursor")
        time.sleep(0.25)

    return records


if __name__ == "__main__":
    funders = fetch_entity("funders", MAX_FUNDERS)
    insts = fetch_entity("institutions", MAX_INSTITUTIONS)
    write_ndjson("layer1_openalex_graph.ndjson", funders + insts)
