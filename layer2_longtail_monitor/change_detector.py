"""Layer 2 (v7): Long-Tail University & Ministry Change-Detection Monitor ($0)."""
import asyncio
import csv
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
import aiohttp
from bs4 import BeautifulSoup
from connectors.common import build_record, write_ndjson

SEED_CSV = Path(os.getenv("LONGTAIL_SEED_CSV", "seeds/elite_global_programs_seed.csv"))
STATE_JSON = Path(os.getenv("LONGTAIL_STATE_JSON", "data/out/longtail_monitor_state.json"))
CHANGES_NDJSON = Path(os.getenv("LONGTAIL_CHANGES_NDJSON", "data/out/longtail_changes.ndjson"))
CONCURRENCY = int(os.getenv("LONGTAIL_CONCURRENCY", "15"))
TIMEOUT_SEC = int(os.getenv("LONGTAIL_TIMEOUT_SEC", "15"))
MAX_PROGRAMS = int(os.getenv("LONGTAIL_MAX_PROGRAMS", "0"))  # 0 = all

DEADLINE_HINT_RE = re.compile(
    r"\b(?:20\d{2}-\d{2}-\d{2}|(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\s+\d{1,2},?\s+20\d{2})\b",
    re.IGNORECASE,
)


def extract_clean_text(html: str) -> str:
    soup = BeautifulSoup(html or "", "lxml")
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()
    text = soup.get_text(" ", strip=True)
    return re.sub(r"\s+", " ", text).strip()


def infer_open_signal(text: str) -> str:
    low = (text or "").lower()
    if any(k in low for k in ("applications are open", "apply now", "call for applications is open", "now accepting applications")):
        return "open"
    if any(k in low for k in ("applications are closed", "application is closed", "deadline has passed", "closed for this cycle")):
        return "closed"
    return "check_page"


def load_seeds(csv_path: Path = SEED_CSV) -> list[dict]:
    if not csv_path.exists():
        return []
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    return rows[:MAX_PROGRAMS] if MAX_PROGRAMS > 0 else rows


async def check_program(
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    prog: dict,
    prev_state: dict,
) -> tuple[dict, dict | None]:
    url = prog["official_url"].strip()
    prior = prev_state.get(url, {})
    headers = {}
    if prior.get("etag"):
        headers["If-None-Match"] = prior["etag"]
    if prior.get("last_modified"):
        headers["If-Modified-Since"] = prior["last_modified"]

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    async with sem:
        try:
            async with session.get(url, headers=headers, allow_redirects=True, timeout=TIMEOUT_SEC) as resp:
                status = resp.status
                etag = resp.headers.get("ETag") or prior.get("etag")
                last_mod = resp.headers.get("Last-Modified") or prior.get("last_modified")

                if status == 304:
                    state_entry = {
                        **prior,
                        "last_http_status": 304,
                        "last_checked_at": now_iso,
                        "changed": False,
                    }
                    return state_entry, None

                body = await resp.text(errors="ignore") if status < 400 else ""
                clean_text = extract_clean_text(body)
                sha256 = hashlib.sha256(clean_text.encode("utf-8")).hexdigest() if clean_text else prior.get("last_content_sha256", "")
                changed = bool(clean_text) and (sha256 != prior.get("last_content_sha256"))
                dl_match = DEADLINE_HINT_RE.search(clean_text) if clean_text else None
                dl_hint = dl_match.group(0) if dl_match else "Check Official Portal"
                open_sig = infer_open_signal(clean_text)

                state_entry = {
                    "slug": prog["slug"],
                    "target_url": url,
                    "etag": etag,
                    "last_modified": last_mod,
                    "last_content_sha256": sha256,
                    "last_http_status": status,
                    "last_checked_at": now_iso,
                    "last_changed_at": now_iso if changed else prior.get("last_changed_at"),
                    "changed": changed,
                    "open_signal": open_sig,
                    "deadline_hint": dl_hint,
                }
                change_event = None
                if changed:
                    change_event = {
                        "slug": prog["slug"],
                        "canonical_name": prog["canonical_name"],
                        "target_url": url,
                        "http_status": status,
                        "prev_sha256": prior.get("last_content_sha256"),
                        "new_sha256": sha256,
                        "open_signal": open_sig,
                        "deadline_hint": dl_hint,
                        "detected_at": now_iso,
                    }
                return state_entry, change_event
        except Exception as exc:
            return {
                **prior,
                "slug": prog["slug"],
                "target_url": url,
                "last_http_status": 0,
                "last_checked_at": now_iso,
                "changed": False,
                "error": str(exc)[:160],
            }, None


async def run_monitor_async(programs: list[dict], prev_state: dict) -> tuple[dict, list[dict]]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiMonitor/7.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    next_state = dict(prev_state)
    changes: list[dict] = []

    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        tasks = [check_program(session, sem, p, prev_state) for p in programs]
        results = await asyncio.gather(*tasks)

    for state_entry, change_event in results:
        url = state_entry.get("target_url")
        if url:
            next_state[url] = state_entry
        if change_event:
            changes.append(change_event)

    return next_state, changes


def seed_to_canonical_records(programs: list[dict], state: dict) -> list[dict]:
    records: list[dict] = []
    for p in programs:
        url = p["official_url"].strip()
        st = state.get(url, {})
        dl = st.get("deadline_hint") or f"Typical close month: {p.get('typical_close_month', 'Rolling')}"
        records.append(
            build_record(
                source_id=f"ELITE-{p['slug'].upper()}",
                title=p["canonical_name"],
                country=p.get("country_iso2", "XX"),
                iso2=p.get("country_iso2", "XX"),
                region="Global",
                track=p.get("category_l1", "scholarships"),
                apply_with=p.get("org_name", "Official Portal"),
                funding="Tier-1 Recurring Program (Check Cycle Details)",
                deadline=dl,
                official_url=url,
                ielts_req="Varies",
                fee_usd=0.0,
                egypt_eligible="Verify",
                description=f"{p['canonical_name']} by {p['org_name']} ({p['recurrence_pattern']})",
                source_trust=99,
            )
        )
    return records


def main() -> None:
    programs = load_seeds()
    if not programs:
        print(f"[WARN] No seed programs found at {SEED_CSV}")
        return

    STATE_JSON.parent.mkdir(parents=True, exist_ok=True)
    CHANGES_NDJSON.parent.mkdir(parents=True, exist_ok=True)
    prev_state = json.loads(STATE_JSON.read_text(encoding="utf-8")) if STATE_JSON.exists() else {}

    next_state, changes = asyncio.run(run_monitor_async(programs, prev_state))
    STATE_JSON.write_text(json.dumps(next_state, indent=2), encoding="utf-8")
    with CHANGES_NDJSON.open("a", encoding="utf-8") as fh:
        for ch in changes:
            fh.write(json.dumps(ch, ensure_ascii=False) + "\n")

    records = seed_to_canonical_records(programs, next_state)
    write_ndjson("layer2_longtail_elite.ndjson", records)
    alive = sum(1 for v in next_state.values() if 200 <= int(v.get("last_http_status") or 0) < 400)
    print(f"[longtail-v7] Checked {len(programs)} Tier-1 programs: alive={alive}, changed={len(changes)}, emitted={len(records)} records.")


if __name__ == "__main__":
    main()
