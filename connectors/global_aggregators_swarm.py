"""Layer 3 (v12): Verified Global Opportunity Aggregators Swarm + Official URL Unwrap ($0)."""
import asyncio
import hashlib
import os
import re
import xml.etree.ElementTree as ET
from pathlib import Path
import aiohttp
from bs4 import BeautifulSoup
from connectors.common import build_record, write_ndjson
from layer2_deep_extractor.official_url_unwrapper import (
    clean_canonical_url,
    save_unwrap_cache,
    unwrap_official_url,
)
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

MAX_UNWRAP_PER_RUN = int(os.getenv("AGG_MAX_UNWRAP_FETCHES", "80"))
CONCURRENCY = int(os.getenv("AGG_CONCURRENCY", "10"))

# Every feed verified HTTP 200 in live source probe
VERIFIED_AGGREGATOR_FEEDS = [
    {"id": "scholars4dev", "url": "https://www.scholars4dev.com/feed/", "type": "rss", "region": "Global", "cat": "scholarships"},
    {"id": "opportunitydesk", "url": "https://opportunitydesk.org/feed/", "type": "rss", "region": "Global", "cat": "fellowships_exchanges"},
    {"id": "opportunitiescorners", "url": "https://opportunitiescorners.com/feed/", "type": "rss", "region": "Global", "cat": "scholarships"},
    {"id": "afterschoolafrica", "url": "https://www.afterschoolafrica.com/feed/", "type": "rss", "region": "Africa", "cat": "scholarships"},
    {"id": "youthopportunitieshub", "url": "https://youthopportunitieshub.com/feed/", "type": "rss", "region": "Global", "cat": "fellowships_exchanges"},
    {"id": "opportunitiescircle", "url": "https://www.opportunitiescircle.com/feed/", "type": "rss", "region": "Global", "cat": "scholarships"},
    {"id": "oyaop", "url": "https://oyaop.com/feed/", "type": "rss", "region": "Global", "cat": "fellowships_exchanges"},
    {"id": "opportunitiesforafricans", "url": "https://www.opportunitiesforafricans.com/feed/", "type": "rss", "region": "Africa", "cat": "scholarships"},
    {"id": "scholarshiproar", "url": "https://scholarshiproar.com/feed/", "type": "rss", "region": "Global", "cat": "scholarships"},
    {"id": "brightscholarship", "url": "https://brightscholarship.com/feed/", "type": "rss", "region": "Global", "cat": "scholarships"},
    {"id": "scholarshipregion", "url": "https://www.scholarshipregion.com/feed/", "type": "rss", "region": "Africa", "cat": "scholarships"},
    {"id": "reliefweb_updates", "url": "https://reliefweb.int/updates/rss.xml", "type": "rss", "region": "Global", "cat": "volunteering_humanitarian"},
    {"id": "studyeu_sitemap", "url": "https://www.study.eu/sitemap.xml", "type": "sitemap", "region": "Europe", "cat": "scholarships"},
    {"id": "isdb_sitemap", "url": "https://www.isdb.org/sitemap.xml", "type": "sitemap", "region": "MENA", "cat": "scholarships"},
    {"id": "adb_sitemap", "url": "https://www.adb.org/sitemap.xml", "type": "sitemap", "region": "Asia", "cat": "grants_funding"},
]

OPP_PATH_RE = re.compile(r"(scholarship|fellowship|grant|funding|intern|bursar|tuition|award|call|opportunity)", re.I)


def parse_aggregator_feed_xml(xml_text: str, feed_meta: dict, max_items: int = 20) -> list[dict]:
    """Parse RSS/Atom <item>/<entry> or Sitemap <loc> into candidate article descriptors."""
    items: list[dict] = []
    if not xml_text:
        return items
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return items

    ftype = feed_meta.get("type", "rss")
    if ftype == "sitemap":
        for loc in root.iter():
            if loc.tag.endswith("loc") and loc.text:
                u = clean_canonical_url(loc.text)
                if not u:
                    continue
                if "sitemap" in u.lower() or not OPP_PATH_RE.search(u):
                    continue
                slug = u.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").title()
                items.append({
                    "title": slug[:140] or "Program Portal",
                    "article_url": u,
                    "summary": f"{slug} ({feed_meta['id']})",
                    "content_html": "",
                })
                if len(items) >= max_items:
                    break
        return items

    for node in root.iter():
        tag = node.tag.split("}")[-1].lower()
        if tag not in ("item", "entry"):
            continue
        title = link = summary = content_html = ""
        for ch in node:
            ctag = ch.tag.split("}")[-1].lower()
            if ctag == "title" and ch.text:
                title = ch.text.strip()
            elif ctag == "link":
                link = (ch.attrib.get("href") or ch.text or "").strip()
            elif ctag in ("description", "summary") and ch.text and not summary:
                summary = ch.text.strip()
            elif ctag == "encoded" and ch.text:
                content_html = ch.text
        link = clean_canonical_url(link)
        if not title or not link:
            continue
        items.append({
            "title": re.sub(r"\s+", " ", title)[:160],
            "article_url": link,
            "summary": BeautifulSoup(summary or "", "lxml").get_text(" ", strip=True)[:450],
            "content_html": content_html or summary,
        })
        if len(items) >= max_items:
            break
    return items


async def _fetch_text(session: aiohttp.ClientSession, sem: asyncio.Semaphore, url: str, timeout: int = 12) -> str:
    async with sem:
        try:
            async with session.get(url, timeout=timeout, allow_redirects=True) as r:
                if r.status == 200:
                    return await r.text(errors="ignore")
        except Exception:
            pass
    return ""


async def harvest_global_aggregators() -> list[dict]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiBot/12.0"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)

    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        raw_feeds = await asyncio.gather(*[_fetch_text(session, sem, f["url"]) for f in VERIFIED_AGGREGATOR_FEEDS])

        parsed_batches: list[tuple[dict, list[dict]]] = []
        to_fetch_articles: list[tuple[int, int, str]] = []

        for f_idx, (meta, xml_txt) in enumerate(zip(VERIFIED_AGGREGATOR_FEEDS, raw_feeds)):
            items = parse_aggregator_feed_xml(xml_txt, meta, max_items=15)
            parsed_batches.append((meta, items))
            for i_idx, item in enumerate(items):
                if len(to_fetch_articles) < MAX_UNWRAP_PER_RUN and not item["content_html"]:
                    to_fetch_articles.append((f_idx, i_idx, item["article_url"]))
                elif len(to_fetch_articles) < MAX_UNWRAP_PER_RUN and "<a " not in item["content_html"].lower():
                    to_fetch_articles.append((f_idx, i_idx, item["article_url"]))

        if to_fetch_articles:
            htmls = await asyncio.gather(*[_fetch_text(session, sem, u, timeout=10) for _, _, u in to_fetch_articles])
            for (f_idx, i_idx, _), html in zip(to_fetch_articles, htmls):
                if html:
                    parsed_batches[f_idx][1][i_idx]["content_html"] = html[:180000]

    records: list[dict] = []
    shard_file = Path(SHARD_STATE_DIR) / "global_aggregators_swarm.json"

    for meta, items in parsed_batches:
        fid = meta["id"]
        c_key = f"agg_{fid}"
        c = get_cursor(c_key, default_page=1)
        batch_recs: list[dict] = []

        for item in items:
            official_url, discovery_url, tier = unwrap_official_url(
                item["article_url"],
                page_html_or_text=item["content_html"],
                follow_redirects=True,
                fetch_if_missing=False,
            )
            title = item["title"]
            summary = item["summary"]
            blob = f"{title} {summary}".lower()
            egypt_ok = "Yes" if any(k in blob for k in ("worldwide", "all nationalities", "international", "egypt", "africa", "mena", "developing countries")) else "Verify"
            no_ielts = "No" if any(k in blob for k in ("no ielts", "without ielts", "ielts is not required")) else "Varies"
            funding = "Fully Funded" if "fully funded" in blob else f"Discovered via {fid}"

            rec = build_record(
                source_id=f"AGG-{fid.upper()}-{hashlib.sha256(item['article_url'].encode()).hexdigest()[:10]}",
                title=title,
                country="Global",
                iso2="XX",
                region=meta["region"],
                track=meta["cat"],
                apply_with=f"Official Link via {fid}",
                funding=funding,
                deadline="Check Portal",
                official_url=official_url,
                ielts_req=no_ielts,
                fee_usd=0.0,
                egypt_eligible=egypt_ok,
                description=summary,
                source_trust=92 if tier == "TIER_1_OFFICIAL" else 80,
            )
            rec["source_provider"] = f"agg_{fid}"
            rec["discovery_source"] = discovery_url
            rec["provenance_tier"] = tier
            batch_recs.append(enrich_record(rec))

        if batch_recs:
            advance_cursor(c_key, next_page=c["last_page"] + 1, discovered_delta=len(batch_recs), shard_file=shard_file)
            records.extend(batch_recs)

    save_unwrap_cache()
    write_ndjson("global_aggregators_swarm.ndjson", records)
    print(f"[aggregators-v12] Feeds={len(VERIFIED_AGGREGATOR_FEEDS)}, records={len(records)}")
    return records


if __name__ == "__main__":
    asyncio.run(harvest_global_aggregators())
