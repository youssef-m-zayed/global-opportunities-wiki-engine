"""Layer 2: Zero-LLM Schema.org JSON-LD Extractor (JobPosting, Course, MonetaryGrant, Event)."""
import json
import re
from bs4 import BeautifulSoup
from connectors.common import build_record
from layer4_quality_engine.classifier_and_scorer import enrich_record

TARGET_SCHEMA_TYPES = {
    "MonetaryGrant": "degree_scholarship",
    "Grant": "research_grant",
    "Scholarship": "degree_scholarship",
    "JobPosting": "internship",
    "Course": "free_course",
    "EducationalOccupationalProgram": "degree_scholarship",
    "Event": "youth_event",
}


def _flatten_jsonld(obj) -> list[dict]:
    items: list[dict] = []
    if isinstance(obj, list):
        for el in obj:
            items.extend(_flatten_jsonld(el))
    elif isinstance(obj, dict):
        if "@graph" in obj:
            items.extend(_flatten_jsonld(obj["@graph"]))
        else:
            items.append(obj)
    return items


def extract_opportunities_from_html(html: str, page_url: str) -> list[dict]:
    soup = BeautifulSoup(html, "lxml")
    extracted: list[dict] = []

    for script in soup.find_all("script", attrs={"type": re.compile(r"application/ld\+json", re.I)}):
        raw = (script.string or script.get_text() or "").strip()
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except Exception:
            continue

        for node in _flatten_jsonld(parsed):
            raw_type = node.get("@type")
            types = raw_type if isinstance(raw_type, list) else [raw_type]
            matched_track = None
            for t in types:
                if t in TARGET_SCHEMA_TYPES:
                    matched_track = TARGET_SCHEMA_TYPES[t]
                    break
            if not matched_track:
                continue

            title = node.get("name") or node.get("title") or ""
            if len(str(title).strip()) < 6:
                continue

            url = node.get("url") or page_url
            deadline = (
                node.get("validThrough")
                or node.get("applicationDeadline")
                or node.get("endDate")
                or "Rolling"
            )
            desc = str(node.get("description") or "")[:300]
            loc = node.get("jobLocation") or node.get("location") or {}
            if isinstance(loc, list) and loc:
                loc = loc[0]
            addr = loc.get("address", {}) if isinstance(loc, dict) else {}
            country = addr.get("addressCountry", "Global") if isinstance(addr, dict) else "Global"
            if isinstance(country, dict):
                country = country.get("name", "Global")
            iso2 = country.upper()[:2] if isinstance(country, str) and len(country) == 2 else "XX"

            rec = build_record(
                source_id=f"SCHEMA-{abs(hash(url + str(title))) % 10**10}",
                title=str(title),
                country=str(country),
                iso2=iso2,
                region="Global",
                track=matched_track,
                apply_with="See Official Portal",
                funding="See Official Portal",
                deadline=str(deadline)[:20],
                official_url=str(url),
                description=desc,
                source_trust=85,
            )
            extracted.append(enrich_record(rec))

    return extracted
