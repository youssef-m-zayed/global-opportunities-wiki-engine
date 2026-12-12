"""Arbeitnow EU & UK Job Board API connector — $0, no API key required."""
import os
import time
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://www.arbeitnow.com/api/job-board-api"
MAX_PAGES = int(os.getenv("ARBEITNOW_MAX_PAGES", "12"))


def fetch_arbeitnow(max_pages: int = MAX_PAGES) -> list[dict]:
    records: list[dict] = []

    for page in range(1, max_pages + 1):
        try:
            resp = requests.get(
                ENDPOINT,
                params={"page": page},
                headers={"User-Agent": "GlobalOpportunitiesWiki/4.1"},
                timeout=30,
            )
            if resp.status_code in (429, 500, 502, 503, 504):
                print(f"[arbeitnow] HTTP {resp.status_code} at page {page}; keeping {len(records)} fetched rows.")
                break
            resp.raise_for_status()
            jobs = resp.json().get("data", [])
        except Exception as exc:
            print(f"[arbeitnow] Stopped at page {page} ({exc}); keeping {len(records)} fetched rows.")
            break

        if not jobs:
            break

        for job in jobs:
            slug = job.get("slug", "")
            title = f"{job.get('title', 'Role')} — {job.get('company_name', '')}".strip(" —")
            location = job.get("location") or "Europe"
            is_remote = job.get("remote", False)
            url = job.get("url") or "https://www.arbeitnow.com/"
            records.append(
                build_record(
                    source_id=f"ARBEIT-{slug[:18]}",
                    title=title,
                    country=location,
                    iso2="DE" if "germany" in location.lower() else "EU",
                    region="Europe",
                    track="remote_job_internship" if is_remote else "eu_job_internship",
                    apply_with="CV / Portfolio",
                    funding="Salaried Role (Remote)" if is_remote else "Salaried Role",
                    deadline="Rolling",
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if is_remote else "Verify",
                    description=" ".join(job.get("tags") or []),
                    source_trust=85,
                )
            )
        time.sleep(1.0)

    return records


if __name__ == "__main__":
    rows = fetch_arbeitnow()
    write_ndjson("arbeitnow.ndjson", rows)
