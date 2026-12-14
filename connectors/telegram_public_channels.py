"""Layer 2 (v12): Zero-Auth Public Telegram Channels Harvester (https://t.me/s/<channel>)."""
import asyncio
import json
import os
import re
from pathlib import Path
import aiohttp
from bs4 import BeautifulSoup
from connectors.common import build_record, write_ndjson
from layer2_deep_extractor.official_url_unwrapper import (
    clean_canonical_url,
    is_rejected_url,
    save_unwrap_cache,
    unwrap_official_url,
)
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

CHANNELS_JSON = Path(os.getenv("TELEGRAM_CHANNELS_JSON", "seeds/telegram_public_channels.json"))
CONCURRENCY = int(os.getenv("TG_CONCURRENCY", "8"))
MAX_UNWRAP_HTTP = int(os.getenv("TG_MAX_UNWRAP_HTTP", "35"))

OPP_SIGNAL_RE = re.compile(
    r"(scholarship|fully\s+funded|fellowship|grant|internship|hackathon|competition|"
    r"course|training|bootcamp|phd|postdoc|master|bachelor|volunteer|apply|deadline|"
    r"\u0645\u0646\u062d\u0629|\u0645\u0645\u0648\u0644\u0629|\u062a\u062f\u0631\u064a\u0628|\u0632\u0645\u0627\u0644\u0629|"
    r"\u0645\u0633\u0627\u0628\u0642\u0629|\u0641\u0631\u0635\u0629|\u062f\u0631\u0627\u0633\u0629|\u0643\u0648\u0631\u0633|\u062a\u0642\u062f\u064a\u0645)",
    re.I,
)
ARABIC_CHAR_RE = re.compile(r"[\u0600-\u06FF]")


def _infer_category_from_text(text: str, hint: str = "scholarships") -> str:
    low = (text or "").lower()
    if any(k in low for k in ("hackathon", "competition", "bounty", "challenge", "\u0645\u0633\u0627\u0628\u0642\u0629")):
        return "hackathons_competitions"
    if any(k in low for k in ("course", "udemy", "bootcamp", "coursera", "python", "mooc", "\u0643\u0648\u0631\u0633", "\u062f\u0648\u0631\u0629")):
        return "courses_training"
    if any(k in low for k in ("volunteer", "solidarity", "\u062a\u0637\u0648\u0639")):
        return "volunteering_humanitarian"
    if any(k in low for k in ("internship", "remote job", "hiring", "developer job", "\u062a\u062f\u0631\u064a\u0628", "\u0648\u0638\u064a\u0641\u0629")):
        return "jobs_internships"
    if any(k in low for k in ("fellowship", "exchange", "summit", "\u0632\u0645\u0627\u0644\u0629", "\u062a\u0628\u0627\u062f\u0644")):
        return "fellowships_exchanges"
    if any(k in low for k in ("scholarship", "fully funded", "tuition", "phd", "master", "\u0645\u0646\u062d\u0629", "\u0645\u0645\u0648\u0644\u0629")):
        return "scholarships"
    return hint or "scholarships"


def parse_telegram_channel_html(
    html: str,
    channel_meta: dict,
    last_seen_msg_id: int = 0,
    unwrap_links: bool = True,
) -> tuple[list[dict], int]:
    """Parse https://t.me/s/<handle> HTML messages strictly newer than last_seen_msg_id."""
    handle = channel_meta["handle"]
    hint = channel_meta.get("category_hint", "scholarships")
    region = channel_meta.get("region", "Global")
    soup = BeautifulSoup(html or "", "lxml")

    records: list[dict] = []
    max_msg_id = last_seen_msg_id

    for msg in soup.select(".tgme_widget_message"):
        data_post = msg.get("data-post") or ""
        m_id = re.search(r"/(\d+)$", data_post)
        msg_id = int(m_id.group(1)) if m_id else 0
        if msg_id <= 0 or msg_id <= last_seen_msg_id:
            continue
        max_msg_id = max(max_msg_id, msg_id)

        txt_el = msg.select_one(".tgme_widget_message_text")
        text = txt_el.get_text(" ", strip=True) if txt_el else ""
        preview_title = msg.select_one(".tgme_widget_message_link_preview .link_preview_title")
        if preview_title:
            text = f"{preview_title.get_text(' ', strip=True)} — {text}".strip(" —")
        if len(text) < 25 or not OPP_SIGNAL_RE.search(text):
            continue

        outbound_urls: list[str] = []
        for a in msg.select("a[href]"):
            href = clean_canonical_url(a.get("href", ""))
            if not href or is_rejected_url(href):
                continue
            if f"t.me/{handle}" in href.lower():
                continue
            outbound_urls.append(href)

        if not outbound_urls:
            continue

        target_url = outbound_urls[0]
        msg_permalink = f"https://t.me/{handle}/{msg_id}"
        if unwrap_links:
            official_url, discovery_url, tier = unwrap_official_url(
                target_url,
                page_html_or_text=str(msg),
                follow_redirects=True,
                fetch_if_missing=False,
            )
            discovery_url = msg_permalink
        else:
            official_url, discovery_url, tier = target_url, msg_permalink, "TIER_2_VERIFIED_AGGREGATOR"

        cat_l1 = _infer_category_from_text(text, hint)
        title = re.split(r"[.\n|]", text, maxsplit=1)[0].strip()[:140]
        if len(title) < 12:
            title = text[:140].strip()

        is_arabic = bool(ARABIC_CHAR_RE.search(text)) or region == "MENA"
        egypt_ok = "Yes" if (is_arabic or any(k in text.lower() for k in ("egypt", "all nationalities", "worldwide", "international", "global"))) else "Verify"
        no_ielts = "No" if any(k in text.lower() for k in ("no ielts", "without ielts", "\u0628\u062f\u0648\u0646 \u0622\u064a\u0644\u062a\u0633", "\u0628\u062f\u0648\u0646 \u0627\u064a\u0644\u062a\u0633")) else "Varies"
        funding = "Fully Funded" if any(k in text.lower() for k in ("fully funded", "full scholarship", "\u0645\u0645\u0648\u0644\u0629 \u0628\u0627\u0644\u0643\u0627\u0645\u0644")) else f"Telegram Channel (@{handle})"

        rec = build_record(
            source_id=f"TG-{handle.upper()}-{msg_id}",
            title=title,
            country="Global",
            iso2="EG" if "egypt" in text.lower() else "XX",
            region=region,
            track=cat_l1,
            apply_with=f"Official Link via @{handle}",
            funding=funding,
            deadline="Check Portal",
            official_url=official_url,
            ielts_req=no_ielts,
            fee_usd=0.0,
            egypt_eligible=egypt_ok,
            description=text[:450],
            source_trust=88 if tier == "TIER_1_OFFICIAL" else 78,
        )
        rec["source_provider"] = "telegram_public"
        rec["category_l1"] = cat_l1
        rec["discovery_source"] = discovery_url
        rec["provenance_tier"] = tier
        records.append(enrich_record(rec))

    return records, max_msg_id


async def _fetch_channel(session: aiohttp.ClientSession, sem: asyncio.Semaphore, meta: dict) -> tuple[dict, str]:
    url = f"https://t.me/s/{meta['handle']}"
    async with sem:
        try:
            async with session.get(url, timeout=12, allow_redirects=True) as r:
                if r.status == 200:
                    return meta, await r.text(errors="ignore")
        except Exception:
            pass
    return meta, ""


async def harvest_telegram_channels() -> list[dict]:
    if not CHANNELS_JSON.exists():
        print(f"[telegram-v12] Missing config {CHANNELS_JSON}")
        return []
    channels = json.loads(CHANNELS_JSON.read_text(encoding="utf-8")).get("verified_http_200_channels", [])
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiBot/12.0"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        pages = await asyncio.gather(*[_fetch_channel(session, sem, ch) for ch in channels])

    all_records: list[dict] = []
    unwrap_budget = MAX_UNWRAP_HTTP
    shard_file = Path(SHARD_STATE_DIR) / "telegram_public_channels.json"

    for meta, html in pages:
        if not html:
            continue
        handle = meta["handle"]
        cursor_key = f"telegram_{handle}"
        cursor = get_cursor(cursor_key, default_page=0)
        last_msg_id = int(cursor.get("last_page", 0))
        recs, new_max_id = parse_telegram_channel_html(
            html,
            meta,
            last_seen_msg_id=last_msg_id,
            unwrap_links=unwrap_budget > 0,
        )
        unwrap_budget = max(0, unwrap_budget - len(recs))
        if new_max_id > last_msg_id:
            advance_cursor(
                cursor_key,
                next_page=new_max_id,
                discovered_delta=len(recs),
                shard_file=shard_file,
            )
        all_records.extend(recs)

    save_unwrap_cache()
    write_ndjson("telegram_public_channels.ndjson", all_records)
    print(f"[telegram-v12] Channels polled={len(channels)}, new_records={len(all_records)}")
    return all_records


if __name__ == "__main__":
    asyncio.run(harvest_telegram_channels())
