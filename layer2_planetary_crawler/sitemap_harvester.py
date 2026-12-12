"""Layer 2B: Global Scholarship & Opportunity Portal Sitemap + Schema.org Harvester ($0)."""
import hashlib
import os
import re
import time
import xml.etree.ElementTree as ET
import requests
from connectors.common import build_record, write_ndjson
from layer2_planetary_crawler.schema_org_extractor import extract_opportunities_from_html

SEED_SITEMAPS = [
    "https://www.opportunitiesforafricans.com/sitemap_index.xml",
    "https://www.scholars4dev.com/sitemap_index.xml",
    "https://www.opportunitiescircle.com/sitemap_index.xml",
    "https://opportunitydesk.org/sitemap_index.xml",
    "https://youthop.com/sitemap_index.xml",
    "https://www.scholarshipportal.com/sitemap.xml",
]

OPP_RE = re.compile(
    r"(scholarship|fellowship|grant|internship|exchange|hackathon|summer-school|bursary|fully-funded|erasmus|phd|masters)",
    re.I,
)
MAX_URLS_PER_SITE = int(os.getenv("SITEMAP_MAX_URLS_PER_SITE", "60"))
MAX_FETCH_HTML = int(os.getenv("SITEMAP_MAX_FETCH_HTML", "25"))
HEADERS = {"User-Agent": "GlobalOpportunitiesWiki/5.0"}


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
    records: list[dict] = []
    seen: set[str] = set()

    for sm_url in SEED_SITEMAPS:
        try:
            r = requests.get(sm_url, headers=HEADERS, timeout=20)
            if r.status_code != 200:
                continue
            children, pages = parse_sitemap_urls(r.content)
            for child in children[:3]:
                if "post" in child.lower() or "scholarship" in child.lower() or len(pages) < MAX_URLS_PER_SITE:
                    try:
                        cr = requests.get(child, headers=HEADERS, timeout=20)
                        if cr.status_code == 200:
                            _, cpages = parse_sitemap_urls(cr.content)
                            pages.extend(cpages)
                    except Exception:
                        continue

            matched = [u for u in pages if OPP_RE.search(u) and u not in seen][:MAX_URLS_PER_SITE]
            fetched = 0
            for url in matched:
                seen.add(url)
                extracted = []
                if fetched < MAX_FETCH_HTML:
                    try:
                        hr = requests.get(url, headers=HEADERS, timeout=12)
                        if hr.status_code == 200:
                            extracted = extract_opportunities_from_html(hr.text, url)
                        fetched += 1
                    except Exception:
                        pass

                if extracted:
                    records.extend(extracted)
                else:
                    slug = url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").strip()
                    title = slug.title()[:200] if len(slug) > 6 else url
                    sid = hashlib.sha1(url.encode("utf-8")).hexdigest()[:12]
                    records.append(
                        build_record(
                            source_id=f"SITEMAP-{sid}",
                            title=title,
                            country="Global",
                            iso2="XX",
                            region="Global",
                            track="scholarship_fellowship",
                            apply_with="Official Portal",
                            funding="Check Official Portal",
                            deadline="Check Official Portal",
                            official_url=url,
                            ielts_req="Varies",
                            fee_usd=0.0,
                            egypt_eligible="Verify",
                            source_trust=80,
                        )
                    )
            time.sleep(0.3)
        except Exception as exc:
            print(f"[sitemap] skipped {sm_url}: {exc}")

    return records


if __name__ == "__main__":
    write_ndjson("layer2_sitemap_discoveries.ndjson", harvest_sitemaps())
