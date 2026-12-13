"""Layer 2 (v9): EURAXESS & EU Research Fellowships Connector (PhD, Postdoc, MSCA, Master across 43 EU countries)."""
import os
import re
import time
import xml.etree.ElementTree as ET
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

SEDIA_URL = "https://api.tech.ec.europa.eu/search-api/prod/rest/search"
EURAXESS_SITEMAPS = [
    "https://euraxess.ec.europa.eu/sitemaps/euraxess-domain-news/sitemap.xml",
    "https://euraxess.ec.europa.eu/sitemaps/euraxess-domain-events/sitemap.xml",
]
PAGES_PER_RUN = int(os.getenv("EURAXESS_PAGES_PER_RUN", "6"))
QUERIES = ["fellowship", "doctoral", "postdoc", "msca", "erasmus", "scholarship"]


def parse_euraxess_sitemap(xml_text: str) -> list[dict]:
    records: list[dict] = []
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return records
    for loc in root.findall(".//{*}loc"):
        url = (loc.text or "").strip()
        if not url:
            continue
        slug = url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").strip()
        if not slug or len(slug) < 6:
            continue
        low = slug.lower()
        if not any(k in low for k in ("fellow", "grant", "phd", "postdoc", "fund", "call", "award", "research", "mobility", "msca", "erasmus", "talent", "train")):
            continue
        rec = build_record(
            source_id=f"EURAXESS-{abs(hash(url)) % 10**10}",
            title=slug.title()[:220],
            country="European Union",
            iso2="EU",
            region="Europe",
            track="fellowship",
            apply_with="EURAXESS Portal",
            funding="EU Research & Mobility Funding",
            deadline="Check Official Portal",
            official_url=url,
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            description="EURAXESS European research fellowship and mobility opportunity",
            source_trust=98,
        )
        records.append(enrich_record(rec))
    return records


def fetch_euraxess_eu() -> list[dict]:
    cursor_key = "euraxess_eu"
    cursor = get_cursor(cursor_key, default_page=1)
    start_page = max(1, int(cursor.get("last_page", 1)))
    headers = {"User-Agent": "GlobalOpportunitiesWiki/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}

    records: list[dict] = []
    seen_urls: set[str] = set()

    # 1. EURAXESS public XML sitemaps
    for sm_url in EURAXESS_SITEMAPS:
        try:
            r = requests.get(sm_url, headers=headers, timeout=20)
            if r.status_code == 200:
                for rec in parse_euraxess_sitemap(r.text):
                    if rec["official_url"] not in seen_urls:
                        seen_urls.add(rec["official_url"])
                        records.append(rec)
        except Exception:
            continue

    # 2. EU SEDIA Research/Fellowship calls rotated via stateful page cursor
    q_idx = (start_page - 1) % len(QUERIES)
    query_term = QUERIES[q_idx]
    for offset in range(PAGES_PER_RUN):
        page_num = ((start_page - 1 + offset) % 20) + 1
        try:
            resp = requests.post(
                SEDIA_URL,
                params={
                    "apiKey": "SEDIA",
                    "text": query_term,
                    "pageSize": 50,
                    "pageNumber": page_num,
                },
                headers=headers,
                timeout=25,
            )
            if resp.status_code != 200:
                break
            results = resp.json().get("results") or []
            if not results:
                break
            for item in results:
                meta = item.get("metadata") or {}
                title_list = meta.get("title") or item.get("title") or ["EU Research Fellowship"]
                title = title_list[0] if isinstance(title_list, list) else str(title_list)
                ident_list = meta.get("identifier") or [item.get("reference") or ""]
                ident = ident_list[0] if isinstance(ident_list, list) else str(ident_list)
                url = item.get("url") or (f"https://ec.europa.eu/info/funding-tenders/opportunities/portal/screen/opportunities/topic-details/{ident.lower()}" if ident else "https://euraxess.ec.europa.eu/")
                if url in seen_urls:
                    continue
                seen_urls.add(url)
                dl_list = meta.get("deadlineDate") or []
                dl_raw = str(dl_list[0])[:10] if isinstance(dl_list, list) and dl_list else "Open"
                rec = build_record(
                    source_id=f"EU-EURAXESS-{ident or abs(hash(url)) % 10**10}",
                    title=str(title)[:220],
                    country="European Union",
                    iso2="EU",
                    region="Europe",
                    track="fellowship" if "fellow" in str(title).lower() or "msca" in str(title).lower() else "eu_grant_erasmus_horizon",
                    apply_with="EU Funding & Tenders / EURAXESS",
                    funding="EU Horizon / MSCA / ERC Grant",
                    deadline=dl_raw,
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes",
                    description=f"European research opportunity ({query_term})",
                    source_trust=99,
                )
                records.append(enrich_record(rec))
            time.sleep(0.3)
        except Exception:
            break

    next_page = start_page + PAGES_PER_RUN
    advance_cursor(
        cursor_key,
        next_page=next_page,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "euraxess_eu.json",
    )
    print(f"[euraxess-v9] page={start_page}->{next_page} query={query_term} records={len(records)}")
    return records


if __name__ == "__main__":
    write_ndjson("euraxess_eu.ndjson", fetch_euraxess_eu())
