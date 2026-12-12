"""ClinicalTrials.gov API v2 connector (500K+ global clinical research studies) — $0, no API key."""
import os
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://clinicaltrials.gov/api/v2/studies"
MAX_STUDIES = int(os.getenv("CLINICALTRIALS_MAX_ROWS", "500"))


def fetch_clinical_trials(max_rows: int = MAX_STUDIES) -> list[dict]:
    records: list[dict] = []
    next_token = None

    while len(records) < max_rows:
        params = {
            "filter.overallStatus": "RECRUITING|NOT_YET_RECRUITING",
            "pageSize": min(100, max_rows - len(records)),
        }
        if next_token:
            params["pageToken"] = next_token

        resp = requests.get(ENDPOINT, params=params, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        studies = payload.get("studies", [])
        if not studies:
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

        next_token = payload.get("nextPageToken")
        if not next_token:
            break

    return records


if __name__ == "__main__":
    rows = fetch_clinical_trials()
    write_ndjson("clinical_trials.ndjson", rows)
