"""Layer 5 (v12): Public Reddit (JSON/RSS) + Open-Source GitHub Opportunity Repos Harvester ($0)."""
import hashlib
import os
import re
import time
import xml.etree.ElementTree as ET
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer2_deep_extractor.official_url_unwrapper import (
    clean_canonical_url,
    is_rejected_url,
    save_unwrap_cache,
    unwrap_official_url,
)
from layer4_quality_engine.classifier_and_scorer import enrich_record
from state.checkpoint_manager import SHARD_STATE_DIR, advance_cursor, get_cursor

SUBREDDITS = [
    ("scholarships", "scholarships"),
    ("studyAbroad", "scholarships"),
    ("hackathons", "hackathons_competitions"),
    ("internships", "jobs_internships"),
    ("udemyfreebies", "courses_training"),
    ("gradadmissions", "scholarships"),
]

GITHUB_JSON_FEEDS = [
    {
        "id": "simplify_summer2026_json",
        "url": "https://raw.githubusercontent.com/SimplifyJobs/Summer2026-Internships/dev/.github/scripts/listings.json",
        "cat": "jobs_internships",
    },
]

GITHUB_MARKDOWN_REPOS = [
    ("simplify_new_grad", "https://raw.githubusercontent.com/SimplifyJobs/New-Grad-Positions/dev/README.md", "jobs_internships"),
    ("vanshb03_summer2026", "https://raw.githubusercontent.com/vanshb03/Summer2026-Internships/dev/README.md", "jobs_internships"),
]

MAX_SIMPLIFY_ROWS = int(os.getenv("GITHUB_MAX_LISTINGS", "600"))
MAX_UNWRAP_COMMUNITY = int(os.getenv("COMMUNITY_MAX_UNWRAP", "50"))


def parse_github_markdown_links(md_text: str, repo_tag: str, cat_l1: str, limit: int = 120) -> list[dict]:
    """Parse Markdown tables or bulleted opportunity links `[Label](https://...)`."""
    records: list[dict] = []
    seen_urls: set[str] = set()

    for line in (md_text or "").splitlines():
        if "|" in line and "http" in line:
            cols = [c.strip() for c in line.strip("|").split("|")]
            if len(cols) >= 3 and not cols[0].startswith("-"):
                m_href = re.search(r'(?:href="|]\()(https?://[^"\)\s]+)', line)
                if not m_href:
                    continue
                url = clean_canonical_url(m_href.group(1))
                if not url or url in seen_urls or is_rejected_url(url):
                    continue
                seen_urls.add(url)
                company = re.sub(r"\[([^\]]+)\]\([^\)]+\)|<[^>]+>|\*\*", r"\1", cols[0]).strip()
                role = re.sub(r"\[([^\]]+)\]\([^\)]+\)|<[^>]+>|\*\*", r"\1", cols[1]).strip()
                loc = re.sub(r"<[^>]+>", " ", cols[2]).strip()
                title = f"{company} — {role}" if role else company
                if len(title) < 6 or "company" in title.lower():
                    continue
                is_remote = "remote" in loc.lower()
                rec = build_record(
                    source_id=f"GH-{repo_tag.upper()}-{hashlib.sha256(url.encode()).hexdigest()[:10]}",
                    title=title[:150],
                    country="Global (Online)" if is_remote else (loc[:60] or "United States"),
                    iso2="XX" if is_remote else "US",
                    region="Global" if is_remote else "North America",
                    track="remote_job_internship" if is_remote else "internship",
                    apply_with=company or "GitHub Open List",
                    funding="Paid / Salaried Internship",
                    deadline="Rolling",
                    official_url=url,
                    ielts_req="No",
                    fee_usd=0.0,
                    egypt_eligible="Yes" if is_remote else "Verify",
                    description=f"{title} | Location: {loc} (source: {repo_tag})",
                    source_trust=90,
                )
                rec["source_provider"] = f"github_{repo_tag}"
                rec["category_l1"] = cat_l1
                rec["discovery_source"] = f"github:{repo_tag}"
                rec["provenance_tier"] = "TIER_2_VERIFIED_AGGREGATOR"
                records.append(enrich_record(rec))
                if len(records) >= limit:
                    break

    if len(records) < limit:
        for m in re.finditer(r"\[([^\]]{8,120})\]\((https?://[^\)]+)\)", md_text or ""):
            title, raw_u = m.group(1).strip(), clean_canonical_url(m.group(2))
            if not raw_u or raw_u in seen_urls or is_rejected_url(raw_u):
                continue
            if "github.com/" in raw_u and any(k in raw_u.lower() for k in ("issues", "pulls", "stargazers", "blob/main/contributing")):
                continue
            seen_urls.add(raw_u)
            rec = build_record(
                source_id=f"GH-{repo_tag.upper()}-{hashlib.sha256(raw_u.encode()).hexdigest()[:10]}",
                title=title[:140],
                country="Global",
                iso2="XX",
                region="Global",
                track=cat_l1,
                apply_with="Official Link",
                funding="See Official Link",
                deadline="Check Portal",
                official_url=raw_u,
                ielts_req="No",
                fee_usd=0.0,
                egypt_eligible="Verify",
                description=f"{title} discovered in GitHub {repo_tag}",
                source_trust=86,
            )
            rec["source_provider"] = f"github_{repo_tag}"
            rec["category_l1"] = cat_l1
            rec["discovery_source"] = f"github:{repo_tag}"
            records.append(enrich_record(rec))
            if len(records) >= limit:
                break

    return records


def fetch_github_opportunities() -> list[dict]:
    records: list[dict] = []
    headers = {"User-Agent": "GlobalOpportunitiesWikiBot/12.0"}

    # 1. Structured SimplifyJobs JSON listings (high-precision active openings)
    for feed in GITHUB_JSON_FEEDS:
        try:
            r = requests.get(feed["url"], headers=headers, timeout=25)
            if r.status_code == 200:
                items = r.json()
                if isinstance(items, list):
                    active = [x for x in items if x.get("active", True) and x.get("is_visible", True) and x.get("url")]
                    for it in active[:MAX_SIMPLIFY_ROWS]:
                        url = clean_canonical_url(it.get("url", ""))
                        if not url or is_rejected_url(url):
                            continue
                        comp = (it.get("company_name") or "Company").strip()
                        title = (it.get("title") or "Internship").strip()
                        locs = it.get("locations") or []
                        loc_str = ", ".join(str(x) for x in locs[:3]) if locs else "Global / Remote"
                        is_remote = "remote" in loc_str.lower()
                        rec = build_record(
                            source_id=f"GH-SIMP-{hashlib.sha256(url.encode()).hexdigest()[:10]}",
                            title=f"{comp} — {title}",
                            country="Global (Online)" if is_remote else (loc_str[:50] or "United States"),
                            iso2="XX" if is_remote else "US",
                            region="Global" if is_remote else "North America",
                            track="remote_job_internship" if is_remote else "internship",
                            apply_with=comp,
                            funding="Paid Internship",
                            deadline="Rolling",
                            official_url=url,
                            ielts_req="No",
                            fee_usd=0.0,
                            egypt_eligible="Yes" if is_remote else "Verify",
                            description=f"{comp} - {title} ({loc_str})",
                            source_trust=92,
                        )
                        rec["source_provider"] = "github_simplify_json"
                        rec["category_l1"] = feed["cat"]
                        rec["discovery_source"] = feed["url"]
                        rec["provenance_tier"] = "TIER_2_VERIFIED_AGGREGATOR"
                        records.append(enrich_record(rec))
        except Exception:
            pass

    # 2. Markdown tables (New Grad + SWE Internships)
    for tag, url, cat in GITHUB_MARKDOWN_REPOS:
        try:
            r = requests.get(url, headers=headers, timeout=20)
            if r.status_code == 200:
                records.extend(parse_github_markdown_links(r.text, tag, cat, limit=150))
        except Exception:
            pass

    # 3. GitHub Search API for awesome scholarship / fellowship / hackathon lists
    try:
        r = requests.get(
            "https://api.github.com/search/repositories",
            params={"q": "awesome scholarships OR awesome fellowships OR awesome hackathons stars:>30", "sort": "updated", "per_page": 6},
            headers={**headers, "Accept": "application/vnd.github+json"},
            timeout=15,
        )
        if r.status_code == 200:
            for repo in (r.json().get("items") or [])[:4]:
                full_name = repo.get("full_name")
                branch = repo.get("default_branch") or "main"
                if not full_name:
                    continue
                raw_readme = f"https://raw.githubusercontent.com/{full_name}/{branch}/README.md"
                rr = requests.get(raw_readme, headers=headers, timeout=12)
                if rr.status_code == 200:
                    low = full_name.lower()
                    cat = "hackathons_competitions" if "hackathon" in low else ("fellowships_exchanges" if "fellowship" in low else "scholarships")
                    records.extend(parse_github_markdown_links(rr.text, full_name.replace("/", "_"), cat, limit=40))
    except Exception:
        pass

    return records


def fetch_reddit_opportunities() -> list[dict]:
    records: list[dict] = []
    headers = {"User-Agent": "linux:global-opportunities-wiki-engine:v12.0 (by /u/global_opp_engine)"}
    unwrap_budget = MAX_UNWRAP_COMMUNITY

    for sub, cat in SUBREDDITS:
        time.sleep(1.5)
        posts: list[tuple[str, str, str]] = []  # (title, link, permalink)

        # Primary: public JSON endpoint; fallback: RSS endpoint; graceful skip on 403/429
        try:
            rj = requests.get(f"https://www.reddit.com/r/{sub}/hot.json?limit=15", headers=headers, timeout=10)
            if rj.status_code == 200:
                for ch in (rj.json().get("data") or {}).get("children") or []:
                    d = ch.get("data") or {}
                    ext_url = clean_canonical_url(d.get("url_overridden_by_dest") or "")
                    if not ext_url and d.get("selftext"):
                        m = re.search(r"https?://[^\s\)\]>]+", d["selftext"])
                        ext_url = clean_canonical_url(m.group(0)) if m else ""
                    if ext_url and "reddit.com" not in ext_url:
                        posts.append((d.get("title", ""), ext_url, f"https://www.reddit.com{d.get('permalink', '')}"))
            else:
                rr = requests.get(f"https://www.reddit.com/r/{sub}/new.rss?limit=15", headers=headers, timeout=10)
                if rr.status_code == 200:
                    root = ET.fromstring(rr.text)
                    for entry in root.iter():
                        if not entry.tag.endswith("entry"):
                            continue
                        t = c_html = perm = ""
                        for child in entry:
                            if child.tag.endswith("title") and child.text:
                                t = child.text.strip()
                            elif child.tag.endswith("link"):
                                perm = child.attrib.get("href", "")
                            elif child.tag.endswith("content") and child.text:
                                c_html = child.text
                        for u in re.findall(r'href="(https?://[^"]+)"', c_html):
                            cu = clean_canonical_url(u)
                            if cu and "reddit.com" not in cu and not is_rejected_url(cu):
                                posts.append((t, cu, perm))
                                break
        except Exception:
            continue

        for title, ext_url, permalink in posts:
            if not title or not ext_url or is_rejected_url(ext_url):
                continue
            if unwrap_budget > 0:
                unwrap_budget -= 1
                official_url, _, tier = unwrap_official_url(ext_url, follow_redirects=True, fetch_if_missing=False)
            else:
                official_url, tier = ext_url, "TIER_3_COMMUNITY_LEAD"
            rec = build_record(
                source_id=f"RED-{sub.upper()}-{hashlib.sha256(ext_url.encode()).hexdigest()[:10]}",
                title=title[:150],
                country="Global",
                iso2="XX",
                region="Global",
                track=cat,
                apply_with=f"r/{sub}",
                funding="Community Verified Link",
                deadline="Check Portal",
                official_url=official_url,
                ielts_req="Varies",
                fee_usd=0.0,
                egypt_eligible="Yes" if "egypt" in title.lower() or "international" in title.lower() else "Verify",
                description=f"{title} via r/{sub}",
                source_trust=86 if tier == "TIER_1_OFFICIAL" else 74,
            )
            rec["source_provider"] = "reddit_public"
            rec["category_l1"] = cat
            rec["discovery_source"] = permalink or f"https://www.reddit.com/r/{sub}"
            rec["provenance_tier"] = tier
            records.append(enrich_record(rec))

    return records


def run() -> list[dict]:
    gh_recs = fetch_github_opportunities()
    red_recs = fetch_reddit_opportunities()
    all_recs = gh_recs + red_recs

    shard_file = Path(SHARD_STATE_DIR) / "reddit_github_opportunities.json"
    c = get_cursor("reddit_github_opportunities", default_page=1)
    advance_cursor("reddit_github_opportunities", next_page=c["last_page"] + 1, discovered_delta=len(all_recs), shard_file=shard_file)

    save_unwrap_cache()
    write_ndjson("reddit_github_opportunities.ndjson", all_recs)
    print(f"[community-v12] github={len(gh_recs)}, reddit={len(red_recs)}, total={len(all_recs)}")
    return all_recs


if __name__ == "__main__":
    run()
