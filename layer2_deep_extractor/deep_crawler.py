"""Layer 2 (v8): Deep 1-Hop Same-Domain Sub-Link & PDF Guidelines Crawler ($0)."""
import asyncio
import csv
import hashlib
import io
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse
import aiohttp
from bs4 import BeautifulSoup
from pypdf import PdfReader

SEED_CSV = Path(os.getenv("LONGTAIL_SEED_CSV", "seeds/elite_global_programs_seed.csv"))
CHANGES_NDJSON = Path(os.getenv("LONGTAIL_CHANGES_NDJSON", "data/out/longtail_changes.ndjson"))
ELITE_NDJSON = Path(os.getenv("ELITE_RAW_NDJSON", "data/raw/layer2_longtail_elite.ndjson"))
CACHE_JSON = Path(os.getenv("DEEP_CRAWL_CACHE_JSON", "data/cache/deep_crawl_cache.json"))
OUT_TEXTS_NDJSON = Path(os.getenv("DEEP_CRAWL_OUT_NDJSON", "data/out/deep_crawled_texts.ndjson"))

CONCURRENCY = int(os.getenv("DEEP_CRAWL_CONCURRENCY", "10"))
TIMEOUT_SEC = int(os.getenv("DEEP_CRAWL_TIMEOUT_SEC", "15"))
MAX_PROGRAMS = int(os.getenv("DEEP_CRAWL_MAX_PROGRAMS", "0"))  # 0 = all
MAX_SUBLINKS = 3
MAX_CHARS_PER_PROGRAM = 40000
MAX_PDF_BYTES = 3 * 1024 * 1024

SUBLINK_RE = re.compile(
    r"(eligib|apply|require|guideline|faq|funding|stipend|scholarship|\.pdf)",
    re.IGNORECASE,
)


def extract_clean_html_text(html: str) -> str:
    soup = BeautifulSoup(html or "", "lxml")
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()
    return re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()


def extract_pdf_text(pdf_bytes: bytes, max_pages: int = 12) -> str:
    if not pdf_bytes or len(pdf_bytes) > MAX_PDF_BYTES:
        return ""
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
        chunks: list[str] = []
        for page in reader.pages[:max_pages]:
            txt = page.extract_text() or ""
            if txt:
                chunks.append(txt)
        return re.sub(r"\s+", " ", " ".join(chunks)).strip()
    except Exception:
        return ""


def discover_high_signal_sublinks(base_url: str, html: str, limit: int = MAX_SUBLINKS) -> list[str]:
    base_host = urlparse(base_url).netloc.lower().removeprefix("www.")
    if not base_host or not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    candidates: list[str] = []
    seen: set[str] = {base_url.rstrip("/")}

    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
            continue
        abs_url = urljoin(base_url, href).split("#")[0]
        parsed = urlparse(abs_url)
        if parsed.scheme not in ("http", "https"):
            continue
        host = parsed.netloc.lower().removeprefix("www.")
        if host != base_host:
            continue
        norm = abs_url.rstrip("/")
        if norm in seen:
            continue
        anchor_blob = f"{abs_url} {a.get_text(' ', strip=True)}"
        if SUBLINK_RE.search(anchor_blob):
            seen.add(norm)
            candidates.append(abs_url)
            if len(candidates) >= limit:
                break
    return candidates


async def _fetch_text_or_pdf(session: aiohttp.ClientSession, url: str) -> tuple[int, str, str]:
    try:
        async with session.get(url, allow_redirects=True, timeout=TIMEOUT_SEC) as resp:
            status = resp.status
            if status >= 400:
                return status, "", ""
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if "application/pdf" in ctype or url.lower().endswith(".pdf"):
                raw = await resp.read()
                return status, "", extract_pdf_text(raw)
            html = await resp.text(errors="ignore")
            return status, html, extract_clean_html_text(html)
    except Exception:
        return 0, "", ""


async def crawl_program(
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    prog: dict,
    cache: dict,
) -> dict:
    url = (prog.get("target_url") or prog.get("official_url") or "").strip()
    slug = prog.get("slug") or hashlib.md5(url.encode("utf-8")).hexdigest()[:12]
    title = prog.get("canonical_name") or prog.get("opportunity_name") or ""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    url_map = cache.setdefault("by_url", {})
    sha_map = cache.setdefault("by_sha256", {})

    async with sem:
        status, html, main_text = await _fetch_text_or_pdf(session, url)

    if status == 0 or status >= 400 or not main_text:
        prev_sha = url_map.get(url)
        if prev_sha and prev_sha in sha_map:
            cached = dict(sha_map[prev_sha])
            cached["cache_hit"] = True
            return cached
        return {
            "slug": slug,
            "canonical_name": title,
            "target_url": url,
            "content_sha256": hashlib.sha256(f"empty|{url}".encode("utf-8")).hexdigest(),
            "sublinks_crawled": [],
            "combined_text": prog.get("description") or title,
            "http_status": status,
            "cache_hit": False,
            "crawled_at_utc": now_iso,
        }

    main_sha = hashlib.sha256(main_text.encode("utf-8")).hexdigest()
    if url_map.get(url) == main_sha and main_sha in sha_map:
        cached = dict(sha_map[main_sha])
        cached["cache_hit"] = True
        return cached

    sublinks = discover_high_signal_sublinks(url, html, limit=MAX_SUBLINKS) if html else []
    sub_texts: list[str] = []
    crawled_subs: list[str] = []
    if sublinks:
        async def _sub(u: str) -> tuple[str, str]:
            async with sem:
                st, _, txt = await _fetch_text_or_pdf(session, u)
                return u, txt if (200 <= st < 400 and txt) else ""

        sub_results = await asyncio.gather(*[_sub(u) for u in sublinks])
        for u, txt in sub_results:
            if txt:
                crawled_subs.append(u)
                sub_texts.append(txt)

    combined = "\n".join([main_text] + sub_texts)[:MAX_CHARS_PER_PROGRAM]
    combined_sha = hashlib.sha256(combined.encode("utf-8")).hexdigest()

    record = {
        "slug": slug,
        "canonical_name": title,
        "target_url": url,
        "main_sha256": main_sha,
        "content_sha256": combined_sha,
        "sublinks_crawled": crawled_subs,
        "combined_text": combined,
        "http_status": status,
        "cache_hit": False,
        "crawled_at_utc": now_iso,
    }
    url_map[url] = main_sha
    sha_map[main_sha] = record
    return record


def load_targets() -> list[dict]:
    items: list[dict] = []
    seen: set[str] = set()
    for path in (CHANGES_NDJSON, ELITE_NDJSON):
        if path.exists() and path.stat().st_size > 0:
            for line in path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                    u = (obj.get("target_url") or obj.get("official_url") or "").strip()
                    if u and u not in seen:
                        seen.add(u)
                        items.append(obj)
                except Exception:
                    continue
    if not items and SEED_CSV.exists():
        with SEED_CSV.open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                u = (row.get("official_url") or "").strip()
                if u and u not in seen:
                    seen.add(u)
                    items.append(row)
    return items[:MAX_PROGRAMS] if MAX_PROGRAMS > 0 else items


async def run_deep_crawler_async(targets: list[dict], cache: dict) -> list[dict]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiDeepCrawler/8.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        return await asyncio.gather(*[crawl_program(session, sem, t, cache) for t in targets])


def main() -> None:
    targets = load_targets()
    CACHE_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_TEXTS_NDJSON.parent.mkdir(parents=True, exist_ok=True)

    cache = json.loads(CACHE_JSON.read_text(encoding="utf-8")) if CACHE_JSON.exists() else {"by_url": {}, "by_sha256": {}}
    results = asyncio.run(run_deep_crawler_async(targets, cache)) if targets else []

    with OUT_TEXTS_NDJSON.open("w", encoding="utf-8") as fh:
        for r in results:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    CACHE_JSON.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
    hits = sum(1 for r in results if r.get("cache_hit"))
    subs = sum(len(r.get("sublinks_crawled") or []) for r in results)
    print(f"[deep-crawler-v8] Crawled {len(results)} programs (cache_hits={hits}, sublinks={subs}) -> {OUT_TEXTS_NDJSON}")


if __name__ == "__main__":
    main()
