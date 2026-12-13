"""Layer 2 (v9): Global Competitions, MLH Hackathons, Kaggle & Public Bug Bounties Connector ($0)."""
import os
from pathlib import Path
import requests
from bs4 import BeautifulSoup
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

KAGGLE_LIST_URL = "https://www.kaggle.com/api/i/competitions.CompetitionService/ListCompetitions"
MLH_URLS = [
    "https://mlh.io/seasons/2027/events",
    "https://mlh.io/seasons/2026/events",
]
BOUNTY_FEEDS = [
    ("HackerOne", "https://raw.githubusercontent.com/arkadiyt/bounty-targets-data/main/data/hackerone_data.json"),
    ("Bugcrowd", "https://raw.githubusercontent.com/arkadiyt/bounty-targets-data/main/data/bugcrowd_data.json"),
]
BOUNTY_BATCH = int(os.getenv("BOUNTY_BATCH_SIZE", "150"))


def parse_mlh_html(html: str) -> list[dict]:
    records: list[dict] = []
    soup = BeautifulSoup(html or "", "lxml")
    for card in soup.select(".event, .event-wrapper"):
        a = card.find("a", href=True)
        if not a:
            continue
        url = a["href"].strip()
        if not url.startswith("http"):
            continue
        title_el = card.select_one(".event-name, h3")
        date_el = card.select_one(".event-date, p")
        loc_el = card.select_one(".event-location")
        title = (title_el.get_text(" ", strip=True) if title_el else "MLH Global Hackathon")[:220]
        dates = (date_el.get_text(" ", strip=True) if date_el else "Open")[:40]
        loc = (loc_el.get_text(" ", strip=True) if loc_el else "Global")[:80]
        is_online = any(k in loc.lower() for k in ("online", "digital", "everywhere", "remote"))
        rec = build_record(
            source_id=f"MLH-{abs(hash(url)) % 10**10}",
            title=title,
            country="Global (Online)" if is_online else loc,
            iso2="XX",
            region="Global",
            track="competition_hackathon",
            apply_with="MLH Registration",
            funding="Hackathon Prizes & Swag",
            deadline=dates,
            official_url=url,
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes" if is_online else "Verify",
            description=f"Major League Hacking event ({loc})",
            source_trust=92,
        )
        records.append(enrich_record(rec))
    return records


def parse_kaggle_competitions(data: dict) -> tuple[list[dict], str | None]:
    records: list[dict] = []
    for comp in data.get("competitions") or []:
        slug = comp.get("competitionName") or ""
        title = comp.get("title") or "Kaggle Competition"
        dl = str(comp.get("deadline") or "Open")[:10]
        url = f"https://www.kaggle.com/competitions/{slug}" if slug else "https://www.kaggle.com/competitions"
        rec = build_record(
            source_id=f"KAGGLE-{comp.get('id', abs(hash(url)) % 10**9)}",
            title=str(title)[:220],
            country="Global (Online)",
            iso2="XX",
            region="Global",
            track="competition_hackathon",
            apply_with="Kaggle Submission",
            funding="Cash Prize / Medals",
            deadline=dl,
            official_url=url,
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            description=str(comp.get("briefDescription") or "")[:300],
            source_trust=96,
        )
        records.append(enrich_record(rec))
    return records, data.get("nextPageToken") or None


def fetch_global_competitions_bounties() -> list[dict]:
    cursor_key = "global_competitions_bounties"
    cursor = get_cursor(cursor_key, default_page=0)
    page_offset = int(cursor.get("last_page", 0))
    next_kag_token = cursor.get("next_cursor")
    headers = {"User-Agent": "GlobalOpportunitiesWiki/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}

    records: list[dict] = []
    seen_urls: set[str] = set()

    def _add(recs: list[dict]) -> None:
        for r in recs:
            u = r.get("official_url", "")
            if u and u not in seen_urls:
                seen_urls.add(u)
                records.append(r)

    # 1. Kaggle public competitions RPC (stateful pageToken cursor)
    new_token = None
    try:
        payload = {"selector": {"listOption": "LIST_OPTION_ACTIVE"}, "pageSize": 50}
        if next_kag_token:
            payload["pageToken"] = next_kag_token
        r = requests.post(KAGGLE_LIST_URL, json=payload, headers=headers, timeout=20)
        if r.status_code == 200:
            k_recs, new_token = parse_kaggle_competitions(r.json())
            _add(k_recs)
    except Exception:
        pass

    # 2. MLH hackathons
    for mlh_url in MLH_URLS:
        try:
            r = requests.get(mlh_url, headers=headers, timeout=20)
            if r.status_code == 200:
                _add(parse_mlh_html(r.text))
        except Exception:
            continue

    # 3. Open Bug Bounty Feeds (sliced statefully across runs)
    for platform, b_url in BOUNTY_FEEDS:
        try:
            r = requests.get(b_url, headers=headers, timeout=25)
            if r.status_code != 200:
                continue
            items = [x for x in r.json() if x.get("offers_bounties", True)]
            if not items:
                continue
            start_i = (page_offset * BOUNTY_BATCH) % len(items)
            batch = items[start_i:start_i + BOUNTY_BATCH]
            for it in batch:
                url = it.get("url") or f"https://hackerone.com/{it.get('handle', '')}"
                name = it.get("name") or it.get("handle") or f"{platform} Bounty"
                rec = build_record(
                    source_id=f"BOUNTY-{platform.upper()}-{it.get('id', abs(hash(url)) % 10**9)}",
                    title=f"{name} Security Bug Bounty ({platform})"[:220],
                    country="Global (Online)",
                    iso2="XX",
                    region="Global",
                    track="competition_hackathon",
                    apply_with="Vulnerability Report",
                    funding="Cash Bounty Prize",
                    deadline="Rolling",
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes",
                    description=f"Paid security bounty program on {platform}",
                    source_trust=88,
                )
                _add([enrich_record(rec)])
        except Exception:
            continue

    advance_cursor(
        cursor_key,
        next_page=page_offset + 1,
        next_cursor=new_token,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "global_competitions_bounties.json",
    )
    print(f"[comp-bounty-v9] offset={page_offset} records={len(records)}")
    return records


if __name__ == "__main__":
    write_ndjson("global_competitions_bounties.ndjson", fetch_global_competitions_bounties())
