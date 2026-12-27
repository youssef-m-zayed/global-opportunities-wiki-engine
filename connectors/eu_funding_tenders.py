"""EU Funding & Tenders Portal (SEDIA API — 799K+ targeted calls) — v16 partitioned slice cursor ($0)."""
import os
import time
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.tech.ec.europa.eu/search-api/prod/rest/search"
MAX_PAGES = int(os.getenv("EU_TENDERS_MAX_PAGES", "25"))
MAX_SEDIA_PAGE = 100

EU_SLICES: tuple[tuple[str, str, str], ...] = (
    ("erasmus_scholarship", "erasmus OR scholarship OR mundus", "degree_scholarship"),
    ("msca_fellowship", "marie sklodowska curie OR fellowship", "fellowship"),
    ("esc_volunteering", "solidarity corps OR youth exchange OR volunteer", "volunteering"),
    ("health_nursing", "nursing OR public health OR clinical training", "research_grant"),
    ("ai_digital", "artificial intelligence OR digital skills OR bootcamp", "free_course"),
    ("horizon_africa_egypt", "egypt OR mediterranean OR africa cooperation", "eu_grant_erasmus_horizon"),
    ("climate_energy", "green deal OR climate OR renewable energy", "eu_grant_erasmus_horizon"),
    ("creative_culture", "creative europe OR media OR journalism", "eu_grant_erasmus_horizon"),
    ("startup_innovation", "eic accelerator OR startup OR sme innovation", "startup_grant"),
    ("research_infra", "research infrastructure OR doctoral network", "fellowship"),
)


def decode_eu_cursor(raw_cursor: str | None, fallback_page: int = 1) -> tuple[int, int]:
    if raw_cursor and ":" in str(raw_cursor):
        parts = str(raw_cursor).split(":", 1)
        try:
            s_idx = max(0, int(parts[0])) % len(EU_SLICES)
            pg = max(1, min(MAX_SEDIA_PAGE, int(parts[1])))
            return s_idx, pg
        except ValueError:
            pass
    if fallback_page > MAX_SEDIA_PAGE:
        return 0, 1
    return 0, max(1, fallback_page)


def fetch_eu_calls(max_pages: int = MAX_PAGES) -> list[dict]:
    c_key = "eu_funding_tenders_v15"
    cur = get_cursor(c_key, default_page=1)
    slice_idx, page = decode_eu_cursor(cur.get("next_cursor"), int(cur.get("last_page", 1)))

    records: list[dict] = []
    pages_done = 0
    while pages_done < max_pages:
        slice_name, query_text, default_track = EU_SLICES[slice_idx]
        params = {
            "apiKey": "SEDIA",
            "text": query_text,
            "pageSize": 50,
            "pageNumber": page,
        }
        try:
            resp = requests.post(
                ENDPOINT,
                params=params,
                headers={"User-Agent": "GlobalOpportunitiesWiki/20.0"},
                timeout=35,
            )
            if resp.status_code in (429, 500, 502, 503, 504):
                print(f"[eu_tenders-v16] HTTP {resp.status_code} slice={slice_name} p={page}; advancing slice.")
                slice_idx = (slice_idx + 1) % len(EU_SLICES)
                page = 1
                pages_done += 1
                continue
            resp.raise_for_status()
            results = resp.json().get("results", [])
        except Exception as exc:
            print(f"[eu_tenders-v16] Timeout/error slice={slice_name} p={page} ({exc}); advancing slice.")
            slice_idx = (slice_idx + 1) % len(EU_SLICES)
            page = 1
            pages_done += 1
            continue

        if not results:
            slice_idx = (slice_idx + 1) % len(EU_SLICES)
            page = 1
            pages_done += 1
            continue

        for item in results:
            md = item.get("metadata") or {}
            item_type = str((md.get("type") or [""])[0]).strip()
            ref = item.get("reference") or (md.get("identifier") or [""])[0]
            title = str((md.get("title") or [item.get("summary") or "EU Funding Call"])[0] or "").strip()
            low_t = title.lower()
            # Purity gate: exclude FAQ/help questions & static portal info entries
            if (
                not title
                or item_type in ("6", "9")
                or title.endswith("?")
                or low_t.startswith(("can i ", "how do ", "how can ", "what is ", "what are ", "where can ", "who can ", "why is "))
            ):
                continue
            deadlines = md.get("deadlineDate") or ["Rolling"]
            status = (md.get("status") or [""])[0]
            prog = (md.get("frameworkProgramme") or ["EU Programme"])[0]
            url = item.get("url") or f"https://ec.europa.eu/info/funding-tenders/opportunities/portal/screen/opportunities/topic-details/{ref}"
            records.append(
                build_record(
                    source_id=f"EU-SEDIA-{str(ref)[:32]}",
                    title=str(title)[:240],
                    country="European Union",
                    iso2="EU",
                    region="Europe",
                    track=default_track,
                    apply_with="EU Funding & Tenders Portal",
                    funding=f"{prog} ({status})".strip(),
                    deadline=str(deadlines[0])[:10],
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if "egypt" in str(query_text).lower() else "Verify",
                    description=f"[{slice_name}] " + str(item.get("summary") or "")[:260],
                    source_trust=99,
                )
            )
        pages_done += 1
        if page >= MAX_SEDIA_PAGE:
            slice_idx = (slice_idx + 1) % len(EU_SLICES)
            page = 1
        else:
            page += 1
        time.sleep(0.25)

    encoded = f"{slice_idx}:{page}"
    advance_cursor(
        c_key,
        next_page=slice_idx * MAX_SEDIA_PAGE + page,
        next_cursor=encoded,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "eu_funding_tenders.json",
    )
    print(f"[eu_tenders-v16] rows={len(records)}, next_cursor={encoded} (slice={EU_SLICES[slice_idx][0]})")
    return records


if __name__ == "__main__":
    write_ndjson("eu_funding_tenders.ndjson", fetch_eu_calls())
