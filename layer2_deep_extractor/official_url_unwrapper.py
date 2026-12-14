"""Layer 1 (v12): Official-URL Unwrapper, Redirect Resolver & Anti-Spam Purity Engine ($0)."""
import hashlib
import json
import os
import re
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse
import requests
from bs4 import BeautifulSoup

CACHE_PATH = Path(os.getenv("URL_UNWRAP_CACHE_JSON", "data/cache/url_unwrap_cache.json"))
REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
HF_DATASET_REPO = os.getenv("HF_DATASET_REPO", "").strip()
V9_RELEASE_TAG = os.getenv("V9_RELEASE_TAG", "latest-planetary-v9")

TRACKING_PARAMS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "utm_id", "fbclid", "gclid", "mc_cid", "mc_eid", "ref", "referrer",
    "source", "_ga", "igshid", "si",
}

SHORTENER_DOMAINS = {
    "bit.ly", "tinyurl.com", "t.co", "goo.gl", "ow.ly", "is.gd", "buff.ly",
    "adf.ly", "shorturl.at", "rb.gy", "cutt.ly", "tiny.cc", "lnkd.in", "rebrand.ly",
}

SPAM_OR_SOCIAL_DOMAINS = {
    "doubleclick.net", "googlesyndication.com", "googleadservices.com",
    "amazon-adsystem.com", "taboola.com", "outbrain.com", "facebook.com",
    "twitter.com", "x.com", "instagram.com", "tiktok.com", "pinterest.com",
    "youtube.com", "youtu.be", "whatsapp.com", "wa.me", "linkedin.com",
}

AGGREGATOR_DOMAINS = {
    "scholars4dev.com", "opportunitydesk.org", "opportunitiesforyouth.org",
    "opportunitiescorners.com", "afterschoolafrica.com", "youthopportunitieshub.com",
    "scholarship-positions.com", "opportunitiescircle.com", "oyaop.com",
    "opportunitiesforafricans.com", "scholarshiproar.com", "brightscholarship.com",
    "scholarshipregion.com", "scholarshipsads.com", "youthop.com", "marj3.com",
    "for9a.com", "truescho.com", "t.me", "telegram.me", "reddit.com", "redd.it",
}

OFFICIAL_HOST_SUFFIXES = (
    ".edu", ".gov", ".int", ".europa.eu", ".un.org", ".ac.uk", ".ac.jp",
    ".edu.eg", ".gov.eg", ".edu.au", ".edu.cn", ".ac.kr", ".edu.sg",
    ".ac.za", ".edu.tr", ".edu.br", ".edu.my", ".edu.sa", ".edu.pl", ".ac.in",
)
OFFICIAL_KNOWN_HOSTS = (
    "who.int", "worldbank.org", "unesco.org", "unicef.org", "undp.org",
    "unv.org", "daad.de", "campusfrance.org", "studyinsweden.se", "cern.ch",
    "isdb.org", "adb.org", "afdb.org", "chevening.org", "fulbright",
    "devpost.com", "kaggle.com", "mlh.io", "euraxess", "ukri.org", "nih.gov", "nsf.gov",
)

APPLY_ANCHOR_RE = re.compile(
    r"\b(apply(?:\s+now|\s+here|\s+online)?|official\s+(?:website|link|page|portal|call|application)|"
    r"scholarship\s+page|application\s+portal|visit\s+website|program\s+page|source\s+link)\b"
    r"|(?:\u062a\u0642\u062f\u064a\u0645|\u0627\u0644\u0645\u0648\u0642\u0639\s+\u0627\u0644\u0631\u0633\u0645\u064a|\u0631\u0627\u0628\u0637\s+\u0627\u0644\u062a\u0642\u062f\u064a\u0645)",
    re.I,
)

_MEM_CACHE: dict[str, list[str]] | None = None


def _host(url: str) -> str:
    try:
        return urlparse(url).netloc.lower().split(":")[0].removeprefix("www.")
    except Exception:
        return ""


def clean_canonical_url(url: str) -> str:
    raw = (url or "").strip()
    if not raw or raw.startswith(("mailto:", "javascript:", "tel:", "#")):
        return ""
    try:
        p = urlparse(raw)
        if p.scheme not in ("http", "https") or not p.netloc:
            return ""
        q = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=False) if k.lower() not in TRACKING_PARAMS]
        clean_p = p._replace(query=urlencode(q, doseq=True), fragment="")
        return urlunparse(clean_p)
    except Exception:
        return ""


def is_rejected_url(url: str) -> bool:
    clean = clean_canonical_url(url)
    if not clean:
        return True
    h = _host(clean)
    low = clean.lower()
    if any(h == d or h.endswith("." + d) for d in SPAM_OR_SOCIAL_DOMAINS):
        return True
    if any(tok in low for tok in ("/sharer", "/intent/tweet", "/share?", "t.me/share")):
        return True
    return False


def is_official_domain(url: str) -> bool:
    h = _host(url)
    if not h:
        return False
    if any(h.endswith(sfx) or f".{sfx.lstrip('.')}." in h for sfx in OFFICIAL_HOST_SUFFIXES):
        return True
    if ".ac." in h or ".edu." in h or ".gov." in h:
        return True
    return any(k in h for k in OFFICIAL_KNOWN_HOSTS)


def classify_provenance_tier(url: str, unwrapped_from_aggregator: bool = False) -> str:
    h = _host(url)
    if is_official_domain(url):
        return "TIER_1_OFFICIAL"
    if any(h == d or h.endswith("." + d) for d in AGGREGATOR_DOMAINS):
        return "TIER_3_COMMUNITY_LEAD"
    if unwrapped_from_aggregator:
        return "TIER_2_VERIFIED_AGGREGATOR"
    return "TIER_2_VERIFIED_AGGREGATOR"


def _load_cache() -> dict[str, list[str]]:
    global _MEM_CACHE
    if _MEM_CACHE is not None:
        return _MEM_CACHE
    CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    if not CACHE_PATH.exists():
        urls = []
        if HF_DATASET_REPO:
            urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/state/url_unwrap_cache.json")
        urls.append(f"https://github.com/{REPO}/releases/download/{V9_RELEASE_TAG}/url_unwrap_cache.json")
        for u in urls:
            try:
                r = requests.get(u, timeout=15)
                if r.status_code == 200 and isinstance(r.json(), dict):
                    CACHE_PATH.write_text(r.text, encoding="utf-8")
                    break
            except Exception:
                continue
    if CACHE_PATH.exists() and CACHE_PATH.stat().st_size > 2:
        try:
            data = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                _MEM_CACHE = data
                return _MEM_CACHE
        except Exception:
            pass
    _MEM_CACHE = {}
    return _MEM_CACHE


def save_unwrap_cache() -> None:
    if _MEM_CACHE is None:
        return
    CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    # Cap cache size conservatively at ~15,000 entries to stay lightweight
    if len(_MEM_CACHE) > 15000:
        keys = list(_MEM_CACHE.keys())[-15000:]
        trimmed = {k: _MEM_CACHE[k] for k in keys}
        CACHE_PATH.write_text(json.dumps(trimmed, ensure_ascii=False), encoding="utf-8")
    else:
        CACHE_PATH.write_text(json.dumps(_MEM_CACHE, ensure_ascii=False), encoding="utf-8")


def _follow_redirects_safely(url: str, timeout: int = 6, max_hops: int = 4) -> str:
    cur = clean_canonical_url(url)
    if not cur:
        return ""
    headers = {"User-Agent": "GlobalOpportunitiesWikiUnwrapper/12.0"}
    for _ in range(max_hops):
        try:
            r = requests.head(cur, headers=headers, allow_redirects=False, timeout=timeout)
            if r.status_code in (405, 403):
                r = requests.get(cur, headers=headers, allow_redirects=False, timeout=timeout, stream=True)
            if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("Location"):
                nxt = clean_canonical_url(urljoin(cur, r.headers["Location"]))
                if not nxt or nxt == cur:
                    break
                cur = nxt
                continue
            return clean_canonical_url(r.url or cur) or cur
        except Exception:
            break
    return cur


def _extract_candidate_links(base_url: str, page_html_or_text: str) -> list[tuple[int, str]]:
    if not page_html_or_text:
        return []
    src_host = _host(base_url)
    candidates: list[tuple[int, str]] = []

    if "<a " in page_html_or_text.lower() or "<html" in page_html_or_text.lower():
        soup = BeautifulSoup(page_html_or_text, "lxml")
        for a in soup.find_all("a", href=True):
            href = clean_canonical_url(urljoin(base_url, a["href"]))
            if not href or is_rejected_url(href):
                continue
            anchor_txt = a.get_text(" ", strip=True)
            parent_txt = a.parent.get_text(" ", strip=True)[:180] if a.parent else ""
            h = _host(href)
            if h == src_host and not APPLY_ANCHOR_RE.search(anchor_txt):
                continue
            score = 0
            if is_official_domain(href):
                score += 100
            if APPLY_ANCHOR_RE.search(anchor_txt):
                score += 75
            elif APPLY_ANCHOR_RE.search(parent_txt):
                score += 40
            if h != src_host:
                score += 35
            if any(h == d or h.endswith("." + d) for d in AGGREGATOR_DOMAINS):
                score -= 55
            if any(h == d or h.endswith("." + d) for d in SHORTENER_DOMAINS):
                score += 10
            if any(href.lower().endswith(ext) for ext in (".png", ".jpg", ".jpeg", ".gif", ".css", ".js", ".svg")):
                continue
            candidates.append((score, href))
    else:
        for m in re.findall(r"https?://[^\s<>'\"\)\]]+", page_html_or_text):
            href = clean_canonical_url(m)
            if not href or is_rejected_url(href):
                continue
            h = _host(href)
            score = (100 if is_official_domain(href) else 20) + (35 if h != src_host else -20)
            if any(h == d or h.endswith("." + d) for d in AGGREGATOR_DOMAINS):
                score -= 55
            candidates.append((score, href))

    candidates.sort(key=lambda x: x[0], reverse=True)
    return candidates


def unwrap_official_url(
    url: str,
    page_html_or_text: str = "",
    *,
    follow_redirects: bool = True,
    fetch_if_missing: bool = False,
    use_cache: bool = True,
) -> tuple[str, str, str]:
    """
    Unwrap aggregator / Telegram / Reddit / shortener URLs to the canonical official URL.
    Returns (canonical_official_url, discovery_source_url, provenance_tier).
    """
    discovery = clean_canonical_url(url) or (url or "").strip()
    if not discovery:
        return "", "", "TIER_3_COMMUNITY_LEAD"

    cache_key = hashlib.sha256(discovery.encode("utf-8")).hexdigest()[:24]
    cache = _load_cache() if use_cache else {}
    if use_cache and not page_html_or_text and cache_key in cache:
        cached = cache[cache_key]
        if isinstance(cached, list) and len(cached) == 3:
            return cached[0], cached[1], cached[2]

    # Fast-path: if discovery is already an official domain and not a shortener
    if is_official_domain(discovery) and not page_html_or_text:
        tier = "TIER_1_OFFICIAL"
        if use_cache:
            cache[cache_key] = [discovery, discovery, tier]
        return discovery, discovery, tier

    content = page_html_or_text or ""
    if not content and fetch_if_missing and not is_official_domain(discovery):
        try:
            resp = requests.get(
                discovery,
                headers={"User-Agent": "GlobalOpportunitiesWikiUnwrapper/12.0"},
                timeout=6,
                allow_redirects=True,
            )
            if resp.status_code == 200:
                discovery = clean_canonical_url(resp.url) or discovery
                content = resp.text[:150000]
        except Exception:
            pass

    candidates = _extract_candidate_links(discovery, content)
    chosen = ""
    for sc, cand in candidates[:5]:
        resolved = _follow_redirects_safely(cand) if (follow_redirects and (_host(cand) in SHORTENER_DOMAINS or sc >= 40)) else cand
        if not resolved or is_rejected_url(resolved):
            continue
        chosen = resolved
        break

    if not chosen:
        resolved_self = _follow_redirects_safely(discovery) if (follow_redirects and _host(discovery) in SHORTENER_DOMAINS) else discovery
        if resolved_self and not is_rejected_url(resolved_self):
            chosen = resolved_self
        else:
            chosen = discovery

    # Reject shortener dead-ends that failed to unwrap
    if _host(chosen) in SHORTENER_DOMAINS:
        chosen = discovery

    unwrapped = _host(chosen) != _host(discovery)
    tier = classify_provenance_tier(chosen, unwrapped_from_aggregator=unwrapped)
    if use_cache:
        cache[cache_key] = [chosen, discovery, tier]
    return chosen, discovery, tier
