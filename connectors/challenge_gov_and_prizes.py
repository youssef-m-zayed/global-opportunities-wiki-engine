"""Layer 2 (v9): Global Challenges, Hackathons & Prize Competitions Connector (Devpost Open+Upcoming + Kaggle + HeroX, $0)."""
import os
import time
from pathlib import Path
import requests
from bs4 import BeautifulSoup
from connectors.common import build_record, write_ndjson
from connectors.global_competitions_bounties import parse_kaggle_competitions
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

DEVPOST_API = "https://devpost.com/api/hackathons"
KAGGLE_LIST_URL = "https://www.kaggle.com/api/i/competitions.CompetitionService/ListCompetitions"
HEROX_URL = "https://www.herox.com/crowdsourcing-projects"
DEVPOST_PAGES = int(os.getenv("CHALLENGE_DEVPOST_PAGES", "30"))
HEADERS = {"User-Agent": "GlobalOpportunitiesWiki/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}


def parse_herox_html(html: str) -> list[dict]:
    records: list[dict] = []
    soup = BeautifulSoup(html or "", "lxml")
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        txt = a.get_text(" ", strip=True)
        if not txt or len(txt) < 10 or len(txt) > 160:
            continue
        if href.startswith("/") and href.count("/") == 1 and not any(x in href for x in ("/crowdsourcing-projects", "/login", "/signup", "/about", "/blog", "/contact", "/pricing", "/faq", "/terms", "/privacy")):
            url = f"https://www.herox.com{href}"
            rec = build_record(
                source_id=f"HEROX-{abs(hash(url)) % 10**10}",
                title=f"HeroX Prize Challenge: {txt}"[:220],
                country="Global (Online)",
                iso2="XX",
                region="Global",
                track="competition_hackathon",
                apply_with="HeroX Innovation Portal",
                funding="Global Prize Competition",
                deadline="Open",
                official_url=url,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Yes",
                source_trust=90,
            )
            rec["category_l1"] = "hackathons_competitions"
            rec = enrich_record(rec)
            rec["category_l1"] = "hackathons_competitions"
            records.append(rec)
    return records


def fetch_challenges_and_prizes() -> list[dict]:
    cursor_key = "challenge_gov_and_prizes"
    cursor = get_cursor(cursor_key, default_page=0)
    page_idx = int(cursor.get("last_page", 0))
    next_kag_token = cursor.get("next_cursor")

    records: list[dict] = []
    seen: set[str] = set()

    def _add(recs: list[dict]) -> None:
        for r in recs:
            u = r["official_url"]
            if u not in seen:
                seen.add(u)
                records.append(r)

    # 1. Devpost Open + Upcoming Hackathons
    for status in ("open", "upcoming"):
        for page in range(1, DEVPOST_PAGES + 1):
            try:
                r = requests.get(DEVPOST_API, params={"page": page, "status[]": status}, headers=HEADERS, timeout=20)
                if r.status_code != 200:
                    break
                hacks = r.json().get("hackathons") or []
                if not hacks:
                    break
                for h in hacks:
                    url = h.get("url") or "https://devpost.com/hackathons"
                    loc = (h.get("displayed_location") or {}).get("location") or "Online"
                    is_online = "online" in str(loc).lower()
                    rec = build_record(
                        source_id=f"DEVPOST-{h.get('id', abs(hash(url)) % 10**9)}",
                        title=str(h.get("title") or "Global Hackathon")[:220],
                        country="Global (Online)" if is_online else str(loc),
                        iso2="XX",
                        region="Global",
                        track="competition_hackathon",
                        apply_with="Devpost Submission",
                        funding=f"Prizes: {h.get('prize_amount') or 'Cash & Awards'}",
                        deadline=str(h.get("submission_period_dates") or "Open")[:40],
                        official_url=url,
                        ielts_req="No",
                        fee_usd=0.0,
                        egypt_eligible="Yes" if is_online else "Verify",
                        source_trust=93,
                    )
                    rec["category_l1"] = "hackathons_competitions"
                    rec = enrich_record(rec)
                    rec["category_l1"] = "hackathons_competitions"
                    _add([rec])
                time.sleep(0.2)
            except Exception:
                break

    # 2. Kaggle Active Competitions (stateful pageToken)
    new_tok = None
    try:
        payload = {"selector": {"listOption": "LIST_OPTION_ACTIVE"}, "pageSize": 100}
        if next_kag_token:
            payload["pageToken"] = next_kag_token
        r = requests.post(KAGGLE_LIST_URL, json=payload, headers=HEADERS, timeout=20)
        if r.status_code == 200:
            k_recs, new_tok = parse_kaggle_competitions(r.json())
            _add(k_recs)
    except Exception:
        pass

    # 3. HeroX Crowdsourcing Prize Challenges
    try:
        r = requests.get(HEROX_URL, headers=HEADERS, timeout=20)
        if r.status_code == 200:
            _add(parse_herox_html(r.text))
    except Exception:
        pass

    advance_cursor(
        cursor_key,
        next_page=page_idx + 1,
        next_cursor=new_tok,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "challenge_gov_and_prizes.json",
    )
    print(f"[challenges-v9] page={page_idx} records={len(records)}")
    return records


if __name__ == "__main__":
    write_ndjson("challenge_gov_and_prizes.ndjson", fetch_challenges_and_prizes())
