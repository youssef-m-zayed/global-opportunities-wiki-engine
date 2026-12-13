"""Layer 2 (v9): Async University, UN/NGO & Research RSS/Atom Swarm (60+ Global Feeds, $0)."""
import asyncio
import os
import xml.etree.ElementTree as ET
from pathlib import Path
import aiohttp
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

CONCURRENCY = int(os.getenv("RSS_SWARM_CONCURRENCY", "20"))
TIMEOUT_SEC = int(os.getenv("RSS_SWARM_TIMEOUT_SEC", "12"))

RSS_FEEDS: list[tuple[str, str, str, str]] = [
    # (provider_label, iso2, default_track, feed_url)
    ("ReliefWeb Jobs", "XX", "humanitarian_job", "https://reliefweb.int/jobs/rss.xml"),
    ("ReliefWeb Training", "XX", "humanitarian_training", "https://reliefweb.int/training/rss.xml"),
    ("OpportunitiesCorners", "XX", "degree_scholarship", "https://opportunitiescorners.com/feed/"),
    ("OpportunitiesForYouth", "XX", "fellowship", "https://opportunitydesk.org/feed/"),
    ("YouthOpportunities", "XX", "fellowship", "https://www.youthop.com/feed"),
    ("ScholarshipPositions", "XX", "degree_scholarship", "https://scholarship-positions.com/feed/"),
    ("Scholars4Dev", "XX", "degree_scholarship", "https://www.scholars4dev.com/feed/"),
    ("AfterSchoolAfrica", "NG", "degree_scholarship", "https://www.afterschoolafrica.com/feed/"),
    ("OpportunitiesForAfricans", "ZA", "fellowship", "https://www.opportunitiesforafricans.com/feed/"),
    ("MARJ3 MENA", "EG", "degree_scholarship", "https://www.marj3.com/feed/"),
    ("For9a MENA", "JO", "degree_scholarship", "https://www.for9a.com/rss"),
    ("StudyAbroadAide", "XX", "degree_scholarship", "https://studyabroadaide.com/feed/"),
    ("DAAD News", "DE", "degree_scholarship", "https://www.daad.de/en/rss/news.xml"),
    ("Oxford University News", "GB", "degree_scholarship", "https://www.ox.ac.uk/news-and-events/rss"),
    ("Cambridge Research", "GB", "research_grant", "https://www.cam.ac.uk/research/rss.xml"),
    ("MIT News Open Learning", "US", "free_course", "https://news.mit.edu/rss/topic/open-learning"),
    ("MIT News Research", "US", "research_grant", "https://news.mit.edu/rss/research"),
    ("Stanford News", "US", "research_grant", "https://news.stanford.edu/feed/"),
    ("Harvard Gazette Grants", "US", "research_grant", "https://news.harvard.edu/gazette/feed/"),
    ("ETH Zurich News", "CH", "research_grant", "https://ethz.ch/en/news-and-events/eth-news.rss.xml"),
    ("CERN Updates", "CH", "research_grant", "https://home.cern/api/news/news/feed.rss"),
    ("ESA Careers & Youth", "FR", "remote_job_internship", "https://www.esa.int/rssfeed/Our_Activities/Space_News"),
    ("Wellcome News", "GB", "research_grant", "https://wellcome.org/news/rss.xml"),
    ("WHO News", "CH", "clinical_research_graph", "https://www.who.int/rss-feeds/news-english.xml"),
    ("UNICEF Press", "US", "volunteering", "https://www.unicef.org/press-releases/rss.xml"),
    ("UNESCO News", "FR", "fellowship", "https://www.unesco.org/en/rss.xml"),
    ("UNDP Opportunities", "US", "volunteering", "https://www.undp.org/rss.xml"),
    ("UNHCR News", "CH", "volunteering", "https://www.unhcr.org/rss.xml"),
    ("World Bank Blogs", "US", "research_grant", "https://blogs.worldbank.org/en/rss.xml"),
    ("EU Horizon Magazine", "EU", "eu_grant_erasmus_horizon", "https://projects.research-and-innovation.ec.europa.eu/en/horizon-magazine/rss.xml"),
    ("UKRI News", "GB", "research_grant", "https://www.ukri.org/feed/"),
    ("NIH News Releases", "US", "research_grant", "https://www.nih.gov/news-events/news-releases/rss.xml"),
    ("NSF Science News", "US", "research_grant", "https://new.nsf.gov/rss/rss_www_news.xml"),
    ("NASA Opportunities", "US", "research_grant", "https://www.nasa.gov/rss/dyn/breaking_news.rss"),
    ("Nature Careers", "GB", "research_grant", "https://www.nature.com/naturecareers/rss"),
    ("Science Careers", "US", "research_grant", "https://www.science.org/action/showFeed?type=etoc&feed=rss&jc=science"),
    ("Times Higher Education", "GB", "degree_scholarship", "https://www.timeshighereducation.com/feeds/news.xml"),
    ("Inside Higher Ed", "US", "degree_scholarship", "https://www.insidehighered.com/rss.xml"),
    ("University World News", "GB", "degree_scholarship", "https://www.universityworldnews.com/rss.php"),
    ("Mozilla Foundation", "US", "startup_grant", "https://foundation.mozilla.org/en/blog/rss/"),
    ("Linux Foundation", "US", "free_course", "https://www.linuxfoundation.org/blog/rss.xml"),
    ("Python PSF Blog", "US", "startup_grant", "https://pyfound.blogspot.com/feeds/posts/default"),
    ("Rust Foundation", "US", "startup_grant", "https://foundation.rust-lang.org/feed.xml"),
    ("GitHub Education Blog", "US", "free_course", "https://github.blog/category/community/education/feed/"),
    ("Google Open Source", "US", "competition_hackathon", "https://opensource.googleblog.com/feeds/posts/default"),
    ("Google Research Blog", "US", "research_grant", "https://research.google/blog/rss/"),
    ("Hugging Face Blog", "US", "free_course", "https://huggingface.co/blog/feed.xml"),
    ("Devpost Blog", "US", "competition_hackathon", "https://info.devpost.com/blog/rss.xml"),
    ("MLH Blog", "US", "competition_hackathon", "https://news.mlh.io/feed"),
    ("WeWorkRemotely", "XX", "remote_job_internship", "https://weworkremotely.com/remote-jobs.rss"),
    ("RemoteOK Jobs", "XX", "remote_job_internship", "https://remoteok.com/remote-jobs.rss"),
    ("Remotive Tech Jobs", "XX", "remote_job_internship", "https://remotive.com/remote-jobs/feed"),
    ("Jobicy Remote", "XX", "remote_job_internship", "https://jobicy.com/feed/newjobs"),
    ("WorkingNomads", "XX", "remote_job_internship", "https://www.workingnomads.com/jobs.rss"),
    ("EuroBrussels Policy", "BE", "eu_job_internship", "https://www.eurobrussels.com/rss"),
    ("Devex Development", "US", "humanitarian_job", "https://www.devex.com/news/rss.xml"),
    ("Idealist Volunteer", "US", "volunteering", "https://www.idealist.org/en/rss"),
    ("GlobalGiving News", "US", "volunteering", "https://www.globalgiving.org/learn/feed/"),
    ("Ashoka Changemakers", "US", "fellowship", "https://www.ashoka.org/en-us/rss.xml"),
    ("Acumen Stories", "US", "fellowship", "https://acumen.org/feed/"),
    ("Campus France News", "FR", "degree_scholarship", "https://www.campusfrance.org/en/rss.xml"),
    ("Nuffic Holland", "NL", "degree_scholarship", "https://www.nuffic.nl/en/rss.xml"),
]

OPP_FILTER_RE_KWS = (
    "scholarship", "fellowship", "grant", "internship", "intern ", "bursary",
    "stipend", "hackathon", "competition", "phd", "postdoc", "funding",
    "volunteer", "training", "course", "call for", "apply", "award", "opportunity",
    "remote", "engineer", "researcher", "doctoral", "master",
)


def parse_rss_or_atom(xml_text: str, provider: str, iso2: str, default_track: str) -> list[dict]:
    records: list[dict] = []
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return records

    items = root.findall(".//item") or root.findall(".//{http://www.w3.org/2005/Atom}entry") or root.findall(".//{*}entry")
    for item in items[:40]:
        title = (item.findtext("title") or item.findtext("{*}title") or "").strip()
        link_el = item.find("link")
        if link_el is None:
            link_el = item.find("{*}link")
        link = ""
        if link_el is not None:
            link = (link_el.attrib.get("href") or link_el.text or "").strip()
        pub_date = (
            item.findtext("pubDate")
            or item.findtext("{*}published")
            or item.findtext("{*}updated")
            or "Open"
        ).strip()
        desc = (item.findtext("description") or item.findtext("{*}summary") or "").strip()

        if not title or not link.startswith("http"):
            continue
        blob = f"{title} {desc}".lower()
        if not any(kw in blob for kw in OPP_FILTER_RE_KWS):
            continue

        rec = build_record(
            source_id=f"RSS-{abs(hash(link)) % 10**10}",
            title=title[:220],
            country="Global" if iso2 == "XX" else iso2,
            iso2=iso2,
            region="Global",
            track=default_track,
            apply_with=provider,
            funding="See Official Feed",
            deadline=pub_date[:25] if pub_date else "Open",
            official_url=link,
            ielts_req="Varies",
            fee_usd=0.0,
            description=desc[:300],
            source_trust=85,
        )
        records.append(enrich_record(rec))
    return records


async def _fetch_feed(session: aiohttp.ClientSession, sem: asyncio.Semaphore, feed: tuple[str, str, str, str]) -> list[dict]:
    provider, iso2, track, url = feed
    async with sem:
        try:
            async with session.get(url, allow_redirects=True, timeout=TIMEOUT_SEC) as resp:
                if resp.status != 200:
                    return []
                txt = await resp.text(errors="ignore")
                return parse_rss_or_atom(txt, provider, iso2, track)
        except Exception:
            return []


async def poll_rss_swarm_async(feeds: list[tuple[str, str, str, str]] = RSS_FEEDS) -> list[dict]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiRSS/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        batches = await asyncio.gather(*[_fetch_feed(session, sem, f) for f in feeds])
    deduped: dict[str, dict] = {}
    for b in batches:
        for rec in b:
            deduped.setdefault(rec["official_url"], rec)
    return list(deduped.values())


def fetch_university_rss_swarm() -> list[dict]:
    cursor_key = "university_rss_swarm"
    cursor = get_cursor(cursor_key, default_page=1)
    records = asyncio.run(poll_rss_swarm_async())
    advance_cursor(
        cursor_key,
        next_page=int(cursor.get("last_page", 1)) + 1,
        discovered_delta=len(records),
        shard_file=Path(SHARD_STATE_DIR) / "university_rss_swarm.json",
    )
    print(f"[rss-swarm-v9] Polled {len(RSS_FEEDS)} global RSS/Atom feeds -> {len(records)} opportunity records.")
    return records


if __name__ == "__main__":
    write_ndjson("university_rss_swarm.ndjson", fetch_university_rss_swarm())
