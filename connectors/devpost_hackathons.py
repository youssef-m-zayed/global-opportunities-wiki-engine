"""Devpost Global Hackathons & Prizes API — $0, Egypt-eligible online/global competitions."""
import os
import time
import requests
from connectors.common import build_record, write_ndjson

ENDPOINT = "https://devpost.com/api/hackathons"
MAX_PAGES = int(os.getenv("DEVPOST_MAX_PAGES", "25"))


def fetch_devpost(max_pages: int = MAX_PAGES) -> list[dict]:
    records: list[dict] = []
    for page in range(1, max_pages + 1):
        try:
            resp = requests.get(
                ENDPOINT,
                params={"page": page, "status[]": "open"},
                headers={"User-Agent": "GlobalOpportunitiesWiki/5.0"},
                timeout=30,
            )
            if resp.status_code in (429, 403, 500, 502, 503):
                print(f"[devpost] HTTP {resp.status_code} at page {page}; keeping {len(records)} rows.")
                break
            resp.raise_for_status()
            hacks = resp.json().get("hackathons") or []
        except Exception as exc:
            print(f"[devpost] Stopped at page {page} ({exc}); keeping {len(records)} rows.")
            break

        if not hacks:
            break

        for h in hacks:
            hid = h.get("id", "")
            title = h.get("title") or "Global Hackathon"
            url = h.get("url") or "https://devpost.com/hackathons"
            prize = h.get("prize_amount") or "Prizes / Cash"
            loc = (h.get("displayed_location") or {}).get("location") or "Online"
            is_online = "online" in str(loc).lower()
            dates = h.get("submission_period_dates") or "Open"
            records.append(
                build_record(
                    source_id=f"DEVPOST-{hid}",
                    title=str(title)[:220],
                    country="Global (Online)" if is_online else str(loc),
                    iso2="XX",
                    region="Global",
                    track="competition_hackathon",
                    apply_with="Project Submission / Team",
                    funding=f"Prizes: {prize}",
                    deadline=str(dates)[:40],
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if is_online else "Verify",
                    description=" ".join(t.get("name", "") for t in (h.get("themes") or [])),
                    source_trust=92,
                )
            )
        time.sleep(0.4)

    return records


if __name__ == "__main__":
    write_ndjson("devpost_hackathons.ndjson", fetch_devpost())
