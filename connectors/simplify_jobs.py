"""SimplifyJobs GitHub JSON connector (Summer 2027 Internships & New Grad) — $0."""
import requests
from connectors.common import build_record, write_ndjson

FEEDS = [
    (
        "SIMP-INT",
        "tech_internship",
        "https://raw.githubusercontent.com/SimplifyJobs/Summer2027-Internships/dev/.github/scripts/listings.json",
    ),
    (
        "SIMP-NG",
        "new_grad_tech",
        "https://raw.githubusercontent.com/SimplifyJobs/New-Grad-Positions/dev/.github/scripts/listings.json",
    ),
]


def fetch_simplify() -> list[dict]:
    records: list[dict] = []

    for prefix, track, feed_url in FEEDS:
        resp = requests.get(feed_url, timeout=30)
        if resp.status_code != 200:
            print(f"[WARN] Skipped {feed_url} (HTTP {resp.status_code})")
            continue
        listings = resp.json()
        for item in listings:
            if not item.get("active", True):
                continue
            company = item.get("company_name") or "Tech Company"
            title = f"{company} — {item.get('title', 'Internship')}"
            url = item.get("url") or "https://github.com/SimplifyJobs/Summer2027-Internships"
            locs = ", ".join(item.get("locations") or ["Global"])
            sponsorship = (item.get("sponsorship") or "").lower()
            egypt_ok = "No" if "does not offer sponsorship" in sponsorship or "u.s. citizenship" in sponsorship else "Yes"
            records.append(
                build_record(
                    source_id=f"{prefix}-{str(item.get('id', ''))[:12]}",
                    title=title,
                    country=locs[:60],
                    iso2="US" if "united states" in locs.lower() or ", ca" in locs.lower() else "XX",
                    region="Americas" if "united states" in locs.lower() else "Global",
                    track=track,
                    apply_with="University Student / Resume",
                    funding="Paid Tech Internship / Role",
                    deadline="Rolling",
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible=egypt_ok,
                    source_trust=90,
                )
            )

    return records


if __name__ == "__main__":
    rows = fetch_simplify()
    write_ndjson("simplify_jobs.ndjson", rows)
