"""Layer 2 (v9): International Volunteering & Youth Exchanges Connector (ESC, SALTO-YOUTH, UNV, ReliefWeb, $0)."""
import re
import xml.etree.ElementTree as ET
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

HEADERS = {"User-Agent": "GlobalOpportunitiesWiki/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}

YOUTH_EUROPA_SITEMAPS = [
    ("volunteering", "volunteering_humanitarian", "https://youth.europa.eu/events/sitemap.xml"),
    ("volunteering", "volunteering_humanitarian", "https://youth.europa.eu/news/sitemap.xml"),
    ("fellowship", "fellowships_exchanges", "https://youth.europa.eu/articles/sitemap.xml"),
]

RELIEFWEB_FEEDS = [
    ("volunteering", "volunteering_humanitarian", "https://reliefweb.int/jobs/rss.xml"),
    ("humanitarian_training", "courses_training", "https://reliefweb.int/training/rss.xml"),
]

CURATED_YOUTH_PORTALS = [
    ("ESC-PORTAL", "European Solidarity Corps Volunteering & Youth Placements", "EU", "volunteering", "volunteering_humanitarian", "https://youth.europa.eu/solidarity_en"),
    ("UNV-ONLINE", "UN Volunteers (UNV) Global & Online Volunteering Assignments", "XX", "volunteering", "volunteering_humanitarian", "https://www.unv.org/become-volunteer"),
    ("SALTO-CAL", "SALTO-YOUTH European Training & Youth Exchange Calendar", "EU", "fellowship", "fellowships_exchanges", "https://www.salto-youth.net/tools/european-training-calendar/"),
    ("IVY-INTERREG", "Interreg Volunteer Youth (IVY) European Volunteering", "EU", "volunteering", "volunteering_humanitarian", "https://www.interregyouth.com/"),
    ("AU-YVC", "African Union Youth Volunteer Corps (AU-YVC)", "ET", "volunteering", "volunteering_humanitarian", "https://au.int/en/volunteer"),
]


def parse_youth_europa_sitemap(xml_text: str, track: str, cat_l1: str, limit: int = 120) -> list[dict]:
    records: list[dict] = []
    for m in re.finditer(r"<loc>(https://youth\.europa\.eu/[^<]+)</loc>", xml_text or ""):
        url = m.group(1).strip()
        slug = url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").replace("_", " ").strip()
        if len(slug) < 6:
            continue
        low = slug.lower()
        if not any(k in low for k in ("solidarity", "volunteer", "youth", "erasmus", "exchange", "discover", "train", "fellow", "call", "grant", "civic", "mobility", "climate")):
            continue
        rec = build_record(
            source_id=f"EYP-{abs(hash(url)) % 10**10}",
            title=f"EU Youth / Solidarity Corps: {slug.title()}"[:220],
            country="European Union",
            iso2="EU",
            region="Europe",
            track=track,
            apply_with="European Youth Portal",
            funding="Funded Volunteering / Youth Mobility (Travel + Living)",
            deadline="Open / Rolling",
            official_url=url,
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes" if "solidarity" in low or "euromed" in low or "mediterranean" in low else "Verify",
            description="European Youth Portal & Solidarity Corps opportunity",
            source_trust=98,
        )
        rec["category_l1"] = cat_l1
        rec = enrich_record(rec)
        rec["category_l1"] = cat_l1
        records.append(rec)
        if len(records) >= limit:
            break
    return records


def parse_reliefweb_volunteer_rss(xml_text: str, track: str, cat_l1: str) -> list[dict]:
    records: list[dict] = []
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return records
    for item in root.findall(".//item")[:100]:
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        desc = (item.findtext("description") or "").strip()
        if not title or not link.startswith("http"):
            continue
        blob = f"{title} {desc}".lower()
        if track == "volunteering" and not any(k in blob for k in ("volunteer", "unv", "intern", "fellow", "youth", "humanitarian", "civic", "officer")):
            continue
        final_cat = "volunteering_humanitarian" if any(k in blob for k in ("volunteer", "unv", "humanitarian", "civic")) else cat_l1
        rec = build_record(
            source_id=f"RWVOL-{abs(hash(link)) % 10**10}",
            title=title[:220],
            country="Global",
            iso2="XX",
            region="Global",
            track=track,
            apply_with="ReliefWeb / UN & NGO",
            funding="Humanitarian Volunteering / Training",
            deadline="Open",
            official_url=link,
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            description=desc[:300],
            source_trust=95,
        )
        rec["category_l1"] = final_cat
        rec = enrich_record(rec)
        rec["category_l1"] = final_cat
        records.append(rec)
    return records


def fetch_volunteering_youth() -> list[dict]:
    cursor_key = "volunteering_youth"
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

    for sid, title, iso2, trk, cat, url in CURATED_YOUTH_PORTALS:
        rec = build_record(
            source_id=sid,
            title=title,
            country="European Union" if iso2 == "EU" else "Global",
            iso2=iso2,
            region="Europe" if iso2 == "EU" else "Global",
            track=trk,
            apply_with="Official Portal",
            funding="Funded Volunteering / Youth Exchange",
            deadline="Rolling",
            official_url=url,
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            source_trust=99,
        )
        rec["category_l1"] = cat
        rec = enrich_record(rec)
        rec["category_l1"] = cat
        _add([rec])

    for trk, cat, sm_url in YOUTH_EUROPA_SITEMAPS:
        try:
            r = requests.get(sm_url, headers=HEADERS, timeout=15)
            if r.status_code == 200:
                _add(parse_youth_europa_sitemap(r.text, trk, cat))
        except Exception:
            continue

    for trk, cat, rss_url in RELIEFWEB_FEEDS:
        try:
            r = requests.get(rss_url, headers=HEADERS, timeout=15)
            if r.status_code == 200:
                _add(parse_reliefweb_volunteer_rss(r.text, trk, cat))
        except Exception:
            continue

    # Optional live check on SALTO-YOUTH training calendar
    try:
        r = requests.get("https://www.salto-youth.net/tools/european-training-calendar/", headers=HEADERS, timeout=10)
        if r.status_code == 200:
            for m in re.finditer(r'href="(/tools/european-training-calendar/training/[^"]+)"[^>]*>([^<]{8,140})<', r.text):
                u = f"https://www.salto-youth.net{m.group(1)}"
                t = m.group(2).strip()
                rec = build_record(
                    source_id=f"SALTO-{abs(hash(u)) % 10**10}",
                    title=f"SALTO-YOUTH Training: {t}"[:220],
                    country="European Union",
                    iso2="EU",
                    region="Europe",
                    track="fellowship",
                    apply_with="SALTO-YOUTH / Erasmus+",
                    funding="Erasmus+ Funded Training & Exchange",
                    deadline="Check Official Portal",
                    official_url=u,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes",
                    source_trust=97,
                )
                rec["category_l1"] = "fellowships_exchanges"
                rec = enrich_record(rec)
                rec["category_l1"] = "fellowships_exchanges"
                _add([rec])
    except Exception:
        pass

    advance_cursor(
        cursor_key,
        next_page=page_idx + 1,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "volunteering_youth.json",
    )
    print(f"[volunteering-v9] page={page_idx} records={len(records)}")
    return records


if __name__ == "__main__":
    write_ndjson("volunteering_youth.ndjson", fetch_volunteering_youth())
