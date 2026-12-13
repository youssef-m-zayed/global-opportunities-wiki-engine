"""Layer 2 (v9): Free Open Courses & Certifications Connector (MIT OCW + Harvard PLL/CS50 + freeCodeCamp, $0)."""
import os
import re
import xml.etree.ElementTree as ET
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

OCW_SITEMAP = "https://ocw.mit.edu/sitemap.xml"
HARVARD_PLL_SITEMAP = "https://pll.harvard.edu/course/sitemap.xml"
FCC_RSS = "https://www.freecodecamp.org/news/rss/"
OCW_BATCH = int(os.getenv("OCW_BATCH_SIZE", "800"))
PLL_BATCH = int(os.getenv("PLL_BATCH_SIZE", "450"))
HEADERS = {"User-Agent": "GlobalOpportunitiesWiki/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}

FLAGSHIP_FREE_COURSES = [
    ("CS50-X", "Harvard CS50x: Introduction to Computer Science (Free Certificate)", "https://cs50.harvard.edu/x/", "Harvard University"),
    ("CS50-PYTHON", "Harvard CS50P: Introduction to Programming with Python (Free)", "https://cs50.harvard.edu/python/", "Harvard University"),
    ("CS50-AI", "Harvard CS50AI: Introduction to Artificial Intelligence with Python", "https://cs50.harvard.edu/ai/", "Harvard University"),
    ("CS50-WEB", "Harvard CS50W: Web Programming with Python and JavaScript", "https://cs50.harvard.edu/web/", "Harvard University"),
    ("STANFORD-FREE", "Stanford Online Free Courses & Engineering Resources", "https://online.stanford.edu/free-courses", "Stanford University"),
    ("OPENLEARN-CAT", "The Open University OpenLearn Free Accredited Courses", "https://www.open.edu/openlearn/free-courses/full-catalogue", "The Open University"),
    ("FASTAI-DL", "fast.ai Practical Deep Learning for Coders (Free Course)", "https://course.fast.ai/", "fast.ai"),
    ("HF-LLM-COURSE", "Hugging Face Free LLM, NLP & Reinforcement Learning Courses", "https://huggingface.co/learn", "Hugging Face"),
]


def _make_course_record(source_id: str, title: str, url: str, provider_name: str) -> dict:
    rec = build_record(
        source_id=source_id,
        title=title[:220],
        country="Global (Online)",
        iso2="XX",
        region="Global",
        track="free_course",
        apply_with=provider_name,
        funding="Free Course / $0 Tuition",
        deadline="Rolling",
        official_url=url,
        ielts_req="No",
        fee_usd=0.0,
        egypt_eligible="Yes",
        description=f"Free open university course from {provider_name}",
        source_trust=98,
    )
    rec["category_l1"] = "courses_training"
    rec = enrich_record(rec)
    rec["category_l1"] = "courses_training"
    rec["funding_type"] = "free_program"
    rec["delivery_mode"] = "remote_online"
    return rec


def parse_ocw_sitemap(xml_text: str, offset: int = 0, limit: int = OCW_BATCH) -> list[dict]:
    urls: list[str] = []
    for m in re.finditer(r"<loc>(https://ocw\.mit\.edu/courses/([^/<]+)/sitemap\.xml)</loc>", xml_text or ""):
        slug = m.group(2)
        course_url = f"https://ocw.mit.edu/courses/{slug}/"
        urls.append((slug, course_url))
    if not urls:
        return []
    start = offset % len(urls)
    selected = urls[start:start + limit]
    if len(selected) < limit and len(urls) > limit:
        selected += urls[:limit - len(selected)]
    records: list[dict] = []
    for slug, url in selected:
        pretty = slug.replace("-", " ").title()
        records.append(_make_course_record(f"MITOCW-{abs(hash(url)) % 10**10}", f"MIT OCW Course: {pretty}", url, "MIT OpenCourseWare"))
    return records


def parse_harvard_pll_sitemap(xml_text: str, limit: int = PLL_BATCH) -> list[dict]:
    records: list[dict] = []
    for m in re.finditer(r"<loc>(https://pll\.harvard\.edu/course/([^/<]+))</loc>", xml_text or ""):
        url, slug = m.group(1), m.group(2)
        pretty = slug.replace("-", " ").title()
        records.append(_make_course_record(f"HARVARDPLL-{abs(hash(url)) % 10**10}", f"Harvard Course: {pretty}", url, "Harvard University"))
        if len(records) >= limit:
            break
    return records


def fetch_free_courses_open() -> list[dict]:
    cursor_key = "free_courses_open"
    cursor = get_cursor(cursor_key, default_page=0)
    page_idx = int(cursor.get("last_page", 0))

    records: list[dict] = []
    seen: set[str] = set()

    def _add(recs: list[dict]) -> None:
        for r in recs:
            u = r["official_url"]
            if u not in seen:
                seen.add(u)
                records.append(r)

    # 1. Flagship CS50 / Stanford / OpenLearn / fast.ai / HF
    _add([_make_course_record(sid, title, url, prov) for sid, title, url, prov in FLAGSHIP_FREE_COURSES])

    # 2. MIT OpenCourseWare (2,500+ courses rotated via stateful offset)
    try:
        r = requests.get(OCW_SITEMAP, headers=HEADERS, timeout=25)
        if r.status_code == 200:
            _add(parse_ocw_sitemap(r.text, offset=page_idx * OCW_BATCH, limit=OCW_BATCH))
    except Exception:
        pass

    # 3. Harvard PLL Course Sitemap (400+ courses)
    try:
        r = requests.get(HARVARD_PLL_SITEMAP, headers=HEADERS, timeout=25)
        if r.status_code == 200:
            _add(parse_harvard_pll_sitemap(r.text, limit=PLL_BATCH))
    except Exception:
        pass

    # 4. freeCodeCamp RSS tutorials & courses
    try:
        r = requests.get(FCC_RSS, headers=HEADERS, timeout=15)
        if r.status_code == 200:
            root = ET.fromstring(r.text)
            for item in root.findall(".//item")[:40]:
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                if title and link.startswith("http"):
                    _add([_make_course_record(f"FCC-{abs(hash(link)) % 10**10}", f"freeCodeCamp Course/Guide: {title}", link, "freeCodeCamp")])
    except Exception:
        pass

    advance_cursor(
        cursor_key,
        next_page=page_idx + 1,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "free_courses_open.json",
    )
    print(f"[free-courses-v9] offset={page_idx} records={len(records)}")
    return records


if __name__ == "__main__":
    write_ndjson("free_courses_open.ndjson", fetch_free_courses_open())
