"""Moat 3 (v13): Autonomous Self-Discovering BFS Source Frontier ($0)."""
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse
import duckdb
import requests
from bs4 import BeautifulSoup
from connectors.common import build_record, write_ndjson
from layer2_deep_extractor.official_url_unwrapper import (
    clean_canonical_url,
    is_official_domain,
    is_rejected_url,
)
from layer4_quality_engine.classifier_and_scorer import enrich_record

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
FRONTIER_JSON = Path(os.getenv("DISCOVERY_FRONTIER_JSON", "state/discovery_frontier.json"))
AUTO_SOURCES_JSON = Path(os.getenv("AUTO_DISCOVERED_SOURCES_JSON", "seeds/auto_discovered_sources.json"))
BLOCKLIST_JSON = Path(os.getenv("DOMAIN_BLOCKLIST_JSON", "state/domain_blocklist.json"))
BFS_MAX_PAGES = int(os.getenv("BFS_MAX_PAGES", "20"))

OPP_LINK_RE = re.compile(r"(scholarship|fellowship|grant|bursary|financial[-_ ]aid|stipend|funding|internship|hackathon|course|rss|feed|sitemap)", re.I)
SPAM_KEYWORDS = ("pay-to-apply", "guaranteed-visa", "essay-mill", "buy-scholarship", "loan-shark", "casino", "betting", "crypto-airdrop")


def _host(url: str) -> str:
    try:
        return urlparse(url).netloc.lower().split(":")[0].removeprefix("www.")
    except Exception:
        return ""


def _load_json(path: Path, default):
    if path.exists() and path.stat().st_size > 2:
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return default


def extract_frontier_candidates(base_url: str, html: str) -> tuple[list[dict], list[str]]:
    """Extract high-signal .edu/.ac/.gov/.org/RSS/sitemap URLs and spam domain detections."""
    soup = BeautifulSoup(html or "", "lxml")
    candidates: list[dict] = []
    spam_hosts: list[str] = []
    seen: set[str] = set()

    for a in soup.find_all("a", href=True):
        href = clean_canonical_url(urljoin(base_url, a["href"]))
        if not href or href in seen:
            continue
        seen.add(href)
        h = _host(href)
        if not h:
            continue
        txt = a.get_text(" ", strip=True)
        low_blob = f"{href} {txt}".lower()
        if is_rejected_url(href) or any(sk in low_blob for sk in SPAM_KEYWORDS):
            spam_hosts.append(h)
            continue
        if is_official_domain(href) or OPP_LINK_RE.search(low_blob):
            kind = "feed" if any(k in href.lower() for k in ("rss", "atom", "/feed", "sitemap")) else "portal"
            candidates.append({
                "url": href,
                "domain": h,
                "title": (txt[:120] or h),
                "kind": kind,
                "official": is_official_domain(href),
            })
    return candidates, sorted(set(spam_hosts))


def run_autonomous_discovery(
    live_pq: Path = LIVE_V6_PARQUET,
    frontier_path: Path = FRONTIER_JSON,
    auto_sources_path: Path = AUTO_SOURCES_JSON,
    blocklist_path: Path = BLOCKLIST_JSON,
    max_pages: int = BFS_MAX_PAGES,
) -> dict:
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    frontier = _load_json(frontier_path, {"queue": [], "visited": []})
    auto_sources = _load_json(auto_sources_path, {"sources": []})
    blocklist = set(_load_json(blocklist_path, []))

    visited_set = set(frontier.get("visited") or [])
    queue: list[str] = list(frontier.get("queue") or [])

    if live_pq.exists() and len(queue) < max_pages:
        con = duckdb.connect()
        seeds = con.execute(
            f"""
            SELECT official_url
            FROM read_parquet('{live_pq.as_posix()}')
            WHERE status <> 'expired'
              AND category_l1 IN ('scholarships', 'fellowships_exchanges', 'courses_training', 'hackathons_competitions')
              AND official_url LIKE 'https://%'
            ORDER BY opportunity_score DESC, source_trust DESC
            LIMIT 60
            """
        ).fetchall()
        for (u,) in seeds:
            cu = clean_canonical_url(u)
            if cu and cu not in visited_set and cu not in queue and _host(cu) not in blocklist:
                queue.append(cu)

    to_crawl = [u for u in queue if u not in visited_set][:max_pages]
    remaining_queue = [u for u in queue if u not in to_crawl]

    headers = {"User-Agent": "GlobalOpportunitiesWikiBFS/13.0"}
    promoted_by_domain = {s["domain"]: s for s in auto_sources.get("sources", []) if isinstance(s, dict) and s.get("domain")}
    discovered_records: list[dict] = []

    for seed_url in to_crawl:
        visited_set.add(seed_url)
        try:
            r = requests.get(seed_url, headers=headers, timeout=8, allow_redirects=True)
            if r.status_code != 200 or "html" not in r.headers.get("Content-Type", "text/html").lower():
                continue
            cands, spams = extract_frontier_candidates(r.url or seed_url, r.text[:180000])
            blocklist.update(spams)
            for c in cands:
                dom = c["domain"]
                if dom in blocklist:
                    continue
                if c["url"] not in visited_set and c["url"] not in remaining_queue and len(remaining_queue) < 500:
                    remaining_queue.append(c["url"])
                if c["official"] and dom not in promoted_by_domain:
                    promoted_by_domain[dom] = {
                        "domain": dom,
                        "url": c["url"],
                        "kind": c["kind"],
                        "discovered_from": seed_url,
                        "discovered_at_utc": now_iso,
                    }
                    rec = build_record(
                        source_id=f"BFS-{hashlib.sha256(c['url'].encode()).hexdigest()[:10]}",
                        title=f"{c['title'][:120]} ({dom})",
                        country="Global",
                        iso2="XX",
                        region="Global",
                        track="degree_scholarship" if "scholar" in c["url"].lower() else "fellowship",
                        apply_with=dom,
                        funding="Auto-Discovered Tier-1 Official Portal",
                        deadline="Check Portal",
                        official_url=c["url"],
                        ielts_req="Varies",
                        fee_usd=0.0,
                        egypt_eligible="Verify",
                        description=f"Autonomous BFS discovered from {seed_url}",
                        source_trust=94,
                    )
                    rec["source_provider"] = "autonomous_bfs"
                    rec["provenance_tier"] = "TIER_1_OFFICIAL"
                    rec["discovery_source"] = seed_url
                    discovered_records.append(enrich_record(rec))
        except Exception:
            continue

    for p in (frontier_path, auto_sources_path, blocklist_path):
        p.parent.mkdir(parents=True, exist_ok=True)

    frontier_path.write_text(
        json.dumps({"updated_at_utc": now_iso, "queue": remaining_queue[:500], "visited": list(visited_set)[-2000:]}, indent=2),
        encoding="utf-8",
    )
    auto_sources_path.write_text(
        json.dumps({"updated_at_utc": now_iso, "total_auto_discovered": len(promoted_by_domain), "sources": list(promoted_by_domain.values())[-500:]}, indent=2),
        encoding="utf-8",
    )
    blocklist_path.write_text(json.dumps(sorted(blocklist)[:1000], indent=2), encoding="utf-8")

    write_ndjson("autonomous_discovered.ndjson", discovered_records)
    summary = {
        "crawled_this_run": len(to_crawl),
        "queue_depth": len(remaining_queue),
        "total_auto_discovered": len(promoted_by_domain),
        "blocklisted_domains": len(blocklist),
        "emitted_records": len(discovered_records),
    }
    print(f"[bfs-discoverer-v13] {summary}")
    return summary


if __name__ == "__main__":
    run_autonomous_discovery()
