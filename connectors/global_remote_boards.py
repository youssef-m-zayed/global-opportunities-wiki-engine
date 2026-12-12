"""Multi-Board Global Remote Jobs & Internships Aggregator (Remotive + RemoteOK + Jobicy) — $0."""
import requests
from connectors.common import build_record, write_ndjson

HEADERS = {"User-Agent": "GlobalOpportunitiesWiki/5.0"}


def fetch_remotive() -> list[dict]:
    out: list[dict] = []
    try:
        resp = requests.get("https://remotive.com/api/remote-jobs", headers=HEADERS, timeout=30)
        resp.raise_for_status()
        for j in resp.json().get("jobs", []):
            loc = j.get("candidate_required_location") or "Worldwide"
            egypt_ok = any(k in loc.lower() for k in ("worldwide", "anywhere", "emea", "africa", "egypt", "global"))
            out.append(
                build_record(
                    source_id=f"REMOTIVE-{j.get('id')}",
                    title=f"{j.get('title', 'Remote Role')} — {j.get('company_name', '')}".strip(" —"),
                    country=loc,
                    iso2="XX",
                    region="Global",
                    track="remote_job_internship",
                    apply_with="CV / Portfolio",
                    funding=j.get("salary") or "Salaried Remote Role",
                    deadline="Rolling",
                    official_url=j.get("url") or "https://remotive.com/",
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if egypt_ok else "Verify",
                    description=" ".join(j.get("tags") or [])[:300],
                    source_trust=88,
                )
            )
    except Exception as exc:
        print(f"[remotive] skipped: {exc}")
    return out


def fetch_remoteok() -> list[dict]:
    out: list[dict] = []
    try:
        resp = requests.get("https://remoteok.com/api", headers=HEADERS, timeout=30)
        resp.raise_for_status()
        items = resp.json()
        for j in items[1:] if isinstance(items, list) and len(items) > 1 else []:
            if not isinstance(j, dict) or not j.get("position"):
                continue
            loc = j.get("location") or "Worldwide"
            out.append(
                build_record(
                    source_id=f"REMOTEOK-{j.get('id')}",
                    title=f"{j.get('position')} — {j.get('company', '')}".strip(" —"),
                    country=loc,
                    iso2="XX",
                    region="Global",
                    track="remote_job_internship",
                    apply_with="CV / Portfolio",
                    funding="Salaried Remote Role",
                    deadline="Rolling",
                    official_url=j.get("url") or "https://remoteok.com/",
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if any(k in loc.lower() for k in ("world", "anywhere", "remote", "emea", "global")) else "Verify",
                    description=" ".join(j.get("tags") or [])[:300],
                    source_trust=86,
                )
            )
    except Exception as exc:
        print(f"[remoteok] skipped: {exc}")
    return out


def fetch_jobicy() -> list[dict]:
    out: list[dict] = []
    try:
        resp = requests.get("https://jobicy.com/api/v2/remote-jobs?count=100", headers=HEADERS, timeout=30)
        resp.raise_for_status()
        for j in resp.json().get("jobs", []):
            loc = j.get("jobGeo") or "Anywhere"
            out.append(
                build_record(
                    source_id=f"JOBICY-{j.get('id')}",
                    title=f"{j.get('jobTitle', 'Remote Role')} — {j.get('companyName', '')}".strip(" —"),
                    country=loc,
                    iso2="XX",
                    region="Global",
                    track="remote_job_internship",
                    apply_with="CV / Portfolio",
                    funding="Salaried Remote Role",
                    deadline="Rolling",
                    official_url=j.get("url") or "https://jobicy.com/",
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if any(k in loc.lower() for k in ("anywhere", "worldwide", "emea", "africa")) else "Verify",
                    description=str(j.get("jobExcerpt") or "")[:300],
                    source_trust=85,
                )
            )
    except Exception as exc:
        print(f"[jobicy] skipped: {exc}")
    return out


if __name__ == "__main__":
    rows = fetch_remotive() + fetch_remoteok() + fetch_jobicy()
    write_ndjson("global_remote_boards.ndjson", rows)
