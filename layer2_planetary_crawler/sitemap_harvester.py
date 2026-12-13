"""Layer 2B (v9): Stateful Global Scholarship & Fellowship Sitemap + Schema.org Harvester ($0)."""
import hashlib
import os
import re
import time
import xml.etree.ElementTree as ET
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer2_planetary_crawler.schema_org_extractor import extract_opportunities_from_html
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

SEED_SITEMAPS = [
    "https://www.opportunitiesforafricans.com/sitemap_index.xml",
    "https://www.scholars4dev.com/sitemap_index.xml",
    "https://www.opportunitiescircle.com/sitemap_index.xml",
    "https://opportunitydesk.org/sitemap_index.xml",
    "https://youthop.com/sitemap_index.xml",
    "https://www.afterschoolafrica.com/sitemap_index.xml",
    "https://www.scholarshipportal.com/sitemap.xml",
    "https://www.wemakescholars.com/sitemap.xml",
    "https://www.findaphd.com/sitemap.xml",
    "https://scholarship-positions.com/sitemap_index.xml",
    "https://opportunitiescorners.com/sitemap_index.xml",
    "https://www.marj3.com/sitemap_index.xml",
    "https://www.for9a.com/sitemap.xml",
    "https://studyabroadaide.com/sitemap_index.xml",
    "https://www.daad.de/sitemap.xml",
]

OPP_RE = re.compile(
    r"(scholarship|fellowship|grant|internship|exchange|hackathon|summer-school|bursary|fully-funded|erasmus|phd|masters)",
    re.I,
)
MAX_URLS_PER_SITE = int(os.getenv("SITEMAP_MAX_URLS_PER_SITE", "120"))
MAX_FETCH_HTML = int(os.getenv("SITEMAP_MAX_FETCH_HTML", "20"))
HEADERS = {"User-Agent": "GlobalOpportunitiesWiki/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}


def parse_sitemap_urls(xml_bytes: bytes) -> tuple[list[str], list[str]]:
    child_sitemaps: list[str] = []
    page_urls: list[str] = []
    try:
        root = ET.fromstring(xml_bytes)
        for elem in root.iter():
            tag = elem.tag.rsplit("}", 1)[-1].lower()
            if tag == "loc" and elem.text:
                loc = elem.text.strip()
                if loc.endswith(".xml") or "sitemap" in loc.lower():
                    child_sitemaps.append(loc)
                else:
                    page_urls.append(loc)
    except Exception:
        pass
    return child_sitemaps, page_urls


def harvest_sitemaps() -> list[dict]:
    cursor_key = "sitemap_harvester"
    cursor = get_cursor(cursor_key, default_page=0)
    run_offset = int(cursor.get("last_page", 0))

    records: list[dict] = []
    seen: set[str] = set()

    for sm_url in SEED_SITEMAPS:
        try:
            r = requests.get(sm_url, headers=HEADERS, timeout=15)
            if r.status_code != 200:
                continue
            children, pages = parse_sitemap_urls(r.content)
            for child in children[:5]:
                if "post" in child.lower() or "scholarship" in child.lower() or "fellowship" in child.lower() or len(pages) < MAX_URLS_PER_SITE * 2:
                    try:
                        cr = requests.get(child, headers=HEADERS, timeout=15)
                        if cr.status_code == 200:
                            _, cpages = parse_sitemap_urls(cr.content)
                            pages.extend(cpages)
                    except Exception:
                        continue

            all_matched = [u for u in pages if OPP_RE.search(u) and u not in seen]
            if not all_matched:
                continue
            start_i = (run_offset * MAX_URLS_PER_SITE) % len(all_matched)
            matched = all_matched[start_i:start_i + MAX_URLS_PER_SITE]
            if len(matched) < MAX_URLS_PER_SITE and len(all_matched) > MAX_URLS_PER_SITE:
                matched += all_matched[:MAX_URLS_PER_SITE - len(matched)]

            fetched = 0
            for url in matched:
                seen.add(url)
                extracted = []
                if fetched < MAX_FETCH_HTML:
                    try:
                        hr = requests.get(url, headers=HEADERS, timeout=10)
                        if hr.status_code == 200:
                            extracted = extract_opportunities_from_html(hr.text, url)
                        fetched += 1
                    except Exception:
                        pass

                if extracted:
                    for er in extracted:
                        records.append(enrich_record(er))
                else:
                    slug = url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").strip()
                    title = slug.title()[:200] if len(slug) > 6 else url
                    sid = hashlib.sha1(url.encode("utf-8")).hexdigest()[:12]
                    low_u = url.lower()
                    trk = "fellowship" if any(k in low_u for k in ("fellowship", "exchange", "summer-school", "erasmus")) else "degree_scholarship"
                    rec = build_record(
                        source_id=f"SITEMAP-{sid}",
                        title=title,
                        country="Global",
                        iso2="XX",
                        region="Global",
                        track=trk,
                        apply_with="Official Portal",
                        funding="Check Official Portal",
                        deadline="Check Official Portal",
                        official_url=url,
                        ielts_req="Varies",
                        fee_usd=0.0,
                        egypt_eligible="Verify",
                        source_trust=85,
                    )
                    records.append(enrich_record(rec))
            time.sleep(0.25)
        except Exception as exc:
            print(f"[sitemap-v9] skipped {sm_url}: {exc}")

    advance_cursor(
        cursor_key,
        next_page=run_offset + 1,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "sitemap_harvester.json",
    )
    print(f"[sitemap-v9] offset={run_offset} portals={len(SEED_SITEMAPS)} records={len(records)}")
    return records


if __name__ == "__main__":
    write_ndjson("layer2_sitemap_discoveries.ndjson", harvest_sitemaps())
