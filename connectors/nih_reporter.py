"""NIH RePORTER API v2 connector (151K+ active biomedical grants/fellowships) — v16 partitioned slice cursor ($0, no key)."""
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://api.reporter.nih.gov/v2/projects/search"
MAX_ROWS = int(os.getenv("NIH_MAX_ROWS", "2500"))
MAX_API_OFFSET = 14900

# Prioritized high-value slices (fellowships, global health training & career awards first)
NIH_SLICES: tuple[tuple[str, list[str], str], ...] = (
    ("fellowships_f", ["F30", "F31", "F32", "F33", "F99"], "fellowship"),
    ("global_health_d43", ["D43", "K43", "G11", "U2R"], "fellowship"),
    ("career_k", ["K01", "K08", "K23", "K24", "K99", "R00"], "fellowship"),
    ("training_t", ["T32", "T34", "T35", "R25", "TL1"], "fellowship"),
    ("exploratory_r21", ["R21", "R03", "R15"], "research_grant"),
    ("major_r01", ["R01"], "research_grant"),
    ("cooperative_u", ["U01", "U19", "U54", "UG3"], "research_grant"),
    ("center_p", ["P01", "P20", "P30", "P50"], "research_grant"),
    ("innovation_sbir", ["R43", "R44", "R41", "R42"], "research_grant"),
)


def decode_slice_cursor(raw_cursor: str | None, fallback_offset: int = 0) -> tuple[int, int]:
    if raw_cursor and ":" in str(raw_cursor):
        parts = str(raw_cursor).split(":", 1)
        try:
            s_idx = max(0, int(parts[0])) % len(NIH_SLICES)
            off = max(0, min(MAX_API_OFFSET, int(parts[1])))
            return s_idx, off
        except ValueError:
            pass
    # Migrate legacy offset cursor cleanly past the 14,999 wall into prioritized fellowships slice
    if fallback_offset >= MAX_API_OFFSET:
        return 0, 0
    return 0, max(0, fallback_offset)


def fetch_nih_projects(max_rows: int = MAX_ROWS) -> list[dict]:
    c_key = "nih_reporter_v15"
    cur = get_cursor(c_key, default_page=0)
    slice_idx, offset = decode_slice_cursor(cur.get("next_cursor"), int(cur.get("last_page", 0)))
    records: list[dict] = []
    page_size = 100
    slices_tried = 0

    while len(records) < max_rows and slices_tried < len(NIH_SLICES):
        slice_name, act_codes, default_track = NIH_SLICES[slice_idx]
        limit = min(page_size, max_rows - len(records), max(1, 15000 - offset))
        body = {
            "criteria": {
                "fiscal_years": [2025, 2026, 2027],
                "activity_codes": act_codes,
            },
            "offset": offset,
            "limit": limit,
            "sort_field": "award_notice_date",
            "sort_order": "desc",
        }
        try:
            resp = requests.post(ENDPOINT, json=body, timeout=30)
            if resp.status_code != 200:
                print(f"[nih-v16] HTTP {resp.status_code} slice={slice_name} off={offset}; advancing slice.")
                slice_idx = (slice_idx + 1) % len(NIH_SLICES)
                offset = 0
                slices_tried += 1
                continue
            payload = resp.json()
        except Exception as exc:
            print(f"[nih-v16] Error slice={slice_name} off={offset} ({exc}); keeping {len(records)} rows.")
            break

        results = payload.get("results", [])
        total = int(((payload.get("meta") or {}).get("total")) or 0)
        if not results:
            slice_idx = (slice_idx + 1) % len(NIH_SLICES)
            offset = 0
            slices_tried += 1
            continue

        for proj in results:
            appl_id = proj.get("appl_id", "")
            title = proj.get("project_title") or "NIH Biomedical Project"
            org = (proj.get("organization") or {}).get("org_name", "Research Institution")
            org_country = (proj.get("organization") or {}).get("org_country", "UNITED STATES")
            end_date = (proj.get("project_end_date") or "Rolling")[:10]
            award_amt = proj.get("award_amount") or 0
            act = str(proj.get("activity_code") or "").upper()
            url = proj.get("project_detail_url") or f"https://reporter.nih.gov/project-details/{appl_id}"
            is_global_or_eg = ("united states" not in org_country.lower()) or act in ("D43", "K43", "G11", "U2R")

            records.append(
                build_record(
                    source_id=f"NIH-{appl_id}",
                    title=f"{title} ({org})" + (f" [{act}]" if act else ""),
                    country=org_country.title(),
                    iso2="EG" if "egypt" in org_country.lower() else ("US" if "united states" in org_country.lower() else "XX"),
                    region="MENA" if "egypt" in org_country.lower() else ("Americas" if "united states" in org_country.lower() else "Global"),
                    track=default_track,
                    apply_with="Cold Email PI / Research Fellowship",
                    funding=f"NIH {act or 'Grant'} (${int(award_amt):,})" if award_amt else f"NIH Funded ({slice_name})",
                    deadline=end_date,
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if ("egypt" in org_country.lower() or act in ("D43", "K43")) else ("Verify" if not is_global_or_eg else "Yes"),
                    description=f"{org} · Activity {act} · Slice {slice_name}",
                    source_trust=100,
                )
            )
            if len(records) >= max_rows:
                break

        offset += len(results)
        if offset >= MAX_API_OFFSET or len(results) < limit or (total and offset >= total):
            slice_idx = (slice_idx + 1) % len(NIH_SLICES)
            offset = 0
            slices_tried += 1

    encoded = f"{slice_idx}:{offset}"
    advance_cursor(
        c_key,
        next_page=slice_idx * 15000 + offset,
        next_cursor=encoded,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "nih_reporter.json",
    )
    print(f"[nih-v16] rows={len(records)}, next_cursor={encoded} (slice={NIH_SLICES[slice_idx][0]})")
    return records


if __name__ == "__main__":
    write_ndjson("nih_reporter.ndjson", fetch_nih_projects())
