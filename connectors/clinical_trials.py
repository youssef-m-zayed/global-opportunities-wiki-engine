"""ClinicalTrials.gov API v2 connector (95K+ recruiting studies) — v15 stateful pageToken cursor ($0, no key)."""
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

ENDPOINT = "https://clinicaltrials.gov/api/v2/studies"
MAX_STUDIES = int(os.getenv("CLINICALTRIALS_MAX_ROWS", "2500"))


def fetch_clinical_trials(max_rows: int = MAX_STUDIES) -> list[dict]:
    c_key = "clinical_trials_v15"
    cur = get_cursor(c_key, default_page=1)
    next_token = cur.get("next_cursor") or None
    page_num = int(cur.get("last_page", 1))
    records: list[dict] = []

    while len(records) < max_rows:
        params = {
            "filter.overallStatus": "RECRUITING|NOT_YET_RECRUITING",
            "pageSize": min(100, max_rows - len(records)),
        }
        if next_token:
            params["pageToken"] = next_token

        try:
            resp = requests.get(ENDPOINT, params=params, timeout=30)
            if resp.status_code == 400 and next_token:
                print("[clinical_trials-v19] Expired/invalid pageToken (HTTP 400); auto-resetting to page 1.")
                next_token = None
                page_num = 1
                params.pop("pageToken", None)
                resp = requests.get(ENDPOINT, params=params, timeout=30)
            if resp.status_code != 200:
                print(f"[clinical_trials-v15] HTTP {resp.status_code}; keeping {len(records)} rows.")
                break
            payload = resp.json()
        except Exception as exc:
            print(f"[clinical_trials-v15] Error ({exc}); keeping {len(records)} rows.")
            break

        studies = payload.get("studies", [])
        if not studies:
            next_token = None
            page_num = 1
            break

        for study in studies:
            proto = study.get("protocolSection", {})
            ident = proto.get("identificationModule", {})
            status_mod = proto.get("statusModule", {})
            sponsor_mod = proto.get("sponsorCollaboratorsModule", {})
            loc_mod = proto.get("contactsLocationsModule", {})
            locs = loc_mod.get("locations") or []
            country = locs[0].get("country", "Global") if locs else "Global"

            nct_id = ident.get("nctId", "")
            title = ident.get("briefTitle") or ident.get("officialTitle") or "Clinical Study"
            sponsor = (sponsor_mod.get("leadSponsor") or {}).get("name", "Research Sponsor")
            comp_date = (status_mod.get("primaryCompletionDateStruct") or {}).get("date", "Rolling")

            records.append(
                build_record(
                    source_id=f"CT-{nct_id}",
                    title=title,
                    country=country,
                    iso2="EG" if country.lower() == "egypt" else "XX",
                    region="MENA" if country.lower() == "egypt" else "Global",
                    track="clinical_research_graph",
                    apply_with="Clinical Researcher / Site Collaborator",
                    funding=f"Sponsored Clinical Study ({sponsor})",
                    deadline=str(comp_date),
                    official_url=f"https://clinicaltrials.gov/study/{nct_id}",
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if country.lower() == "egypt" else "Verify",
                    description=sponsor,
                    source_trust=100,
                )
            )
            if len(records) >= max_rows:
                break

        page_num += 1
        next_token = payload.get("nextPageToken")
        if not next_token:
            page_num = 1
            break

    advance_cursor(
        c_key,
        next_page=page_num,
        next_cursor=next_token or "",
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "clinical_trials.json",
    )
    print(f"[clinical_trials-v15] rows={len(records)}, next_page={page_num}, has_token={bool(next_token)}")
    return records


if __name__ == "__main__":
    write_ndjson("clinical_trials.ndjson", fetch_clinical_trials())
