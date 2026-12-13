"""Layer 2 (v9): Stateful Hybrid Deep Eligibility & Benefit Extractor (Pending Queue + Gemini + SHA-256 Cache)."""
import asyncio
import csv
import hashlib
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
import aiohttp
import requests
from bs4 import BeautifulSoup

SEED_CSV = Path(os.getenv("LONGTAIL_SEED_CSV", "seeds/elite_global_programs_seed.csv"))
DEEP_CRAWL_NDJSON = Path(os.getenv("DEEP_CRAWL_OUT_NDJSON", "data/out/deep_crawled_texts.ndjson"))
CHANGES_NDJSON = Path(os.getenv("LONGTAIL_CHANGES_NDJSON", "data/out/longtail_changes.ndjson"))
ELITE_NDJSON = Path(os.getenv("ELITE_RAW_NDJSON", "data/raw/layer2_longtail_elite.ndjson"))
CACHE_JSON = Path(os.getenv("ELIGIBILITY_CACHE_JSON", "data/cache/eligibility_cache.json"))
OUT_RULES_NDJSON = Path(os.getenv("V7_RULES_NDJSON", "data/out/v7_eligibility_rules.ndjson"))

REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
HF_DATASET_REPO = os.getenv("HF_DATASET_REPO", "").strip()
V9_RELEASE_TAG = os.getenv("V9_RELEASE_TAG", "latest-planetary-v9")

CONCURRENCY = int(os.getenv("EXTRACTOR_CONCURRENCY", "16"))
TIMEOUT_SEC = int(os.getenv("EXTRACTOR_TIMEOUT_SEC", "12"))
MAX_RECORDS = int(os.getenv("EXTRACTOR_MAX_RECORDS", "0"))
QUEUE_BATCH = int(os.getenv("EXTRACTOR_QUEUE_BATCH", "250"))

DOC_PATTERNS = [
    ("transcript", ("academic transcript", "official transcript", "transcripts")),
    ("cv_resume", ("curriculum vitae", "cv", "resume")),
    ("recommendation_letters", ("recommendation letter", "letter of recommendation", "letters of recommendation", "reference letter", "referee")),
    ("motivation_letter", ("motivation letter", "letter of motivation", "cover letter")),
    ("statement_of_purpose", ("statement of purpose", "personal statement", "study plan")),
    ("research_proposal", ("research proposal", "research plan")),
    ("passport", ("valid passport", "passport copy", "copy of passport")),
    ("language_certificate", ("ielts", "toefl", "english proficiency certificate", "medium of instruction")),
    ("degree_certificate", ("degree certificate", "diploma", "graduation certificate", "bachelor's certificate")),
]

GEMINI_RESPONSE_SCHEMA = {
    "type": "OBJECT",
    "properties": {
        "eligible_iso2_allow": {"type": "ARRAY", "items": {"type": "STRING"}},
        "eligible_iso2_deny": {"type": "ARRAY", "items": {"type": "STRING"}},
        "min_age": {"type": "INTEGER", "nullable": True},
        "max_age": {"type": "INTEGER", "nullable": True},
        "allowed_current_degrees": {"type": "ARRAY", "items": {"type": "STRING"}},
        "target_degrees": {"type": "ARRAY", "items": {"type": "STRING"}},
        "min_gpa_percent": {"type": "NUMBER", "nullable": True},
        "english_test_policy": {"type": "STRING"},
        "min_ielts_score": {"type": "NUMBER", "nullable": True},
        "tuition_pct": {"type": "INTEGER", "nullable": True},
        "monthly_stipend_usd": {"type": "INTEGER", "nullable": True},
        "flights_covered": {"type": "BOOLEAN"},
        "housing_covered": {"type": "BOOLEAN"},
        "visa_covered": {"type": "BOOLEAN"},
        "health_insurance_covered": {"type": "BOOLEAN"},
        "required_documents": {"type": "ARRAY", "items": {"type": "STRING"}},
        "evidence_quotes": {
            "type": "ARRAY",
            "items": {
                "type": "OBJECT",
                "properties": {
                    "field": {"type": "STRING"},
                    "quote": {"type": "STRING"},
                },
                "required": ["field", "quote"],
            },
        },
        "extraction_confidence": {"type": "NUMBER"},
    },
    "required": [
        "eligible_iso2_allow",
        "english_test_policy",
        "evidence_quotes",
        "extraction_confidence",
    ],
}


def bootstrap_eligibility_cache(cache_path: Path = CACHE_JSON) -> None:
    if cache_path.exists() and cache_path.stat().st_size > 2:
        return
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    urls: list[str] = []
    if HF_DATASET_REPO:
        urls.append(f"https://huggingface.co/datasets/{HF_DATASET_REPO}/resolve/main/state/eligibility_cache.json")
    urls.append(f"https://github.com/{REPO}/releases/download/{V9_RELEASE_TAG}/eligibility_cache.json")
    for url in urls:
        try:
            r = requests.get(url, timeout=20)
            if r.status_code == 200 and isinstance(r.json(), dict):
                cache_path.write_text(r.text, encoding="utf-8")
                print(f"[extractor-v9] Bootstrapped eligibility cache from {url}")
                return
        except Exception:
            continue


def fetch_pending_slugs_from_supabase(db_url: str) -> set[str]:
    if not db_url:
        return set()
    try:
        import psycopg
        with psycopg.connect(db_url, connect_timeout=10) as pg:
            with pg.cursor() as cur:
                cur.execute(
                    """
                    SELECT pe.slug
                    FROM public.program_entities pe
                    LEFT JOIN public.program_cycles pc ON pc.entity_id = pe.entity_id
                    LEFT JOIN public.eligibility_rules er ON er.cycle_id = pc.cycle_id
                    WHERE er.rule_id IS NULL OR er.extraction_method <> 'hybrid'
                    ORDER BY pe.verified_tier ASC, pe.slug ASC
                    """
                )
                return {r[0] for r in cur.fetchall() if r[0]}
    except Exception:
        return set()


def html_to_clean_text(html: str) -> str:
    soup = BeautifulSoup(html or "", "lxml")
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()
    return re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()


def _snippet(text: str, start: int, end: int, pad: int = 45) -> str:
    s = max(0, start - pad)
    e = min(len(text), end + pad)
    return text[s:e].strip()


def extract_eligibility_from_text(
    text: str,
    url: str = "",
    title: str = "",
    slug: str = "",
    cycle_label: str = "2026-2027",
    content_sha256: str = "",
) -> dict:
    clean = re.sub(r"\s+", " ", text or "").strip()
    low = clean.lower()
    quotes: list[dict] = []

    def add_quote(field: str, match_obj: re.Match | None) -> None:
        if match_obj and len(quotes) < 16:
            q = _snippet(clean, match_obj.start(), match_obj.end())
            if q:
                quotes.append({"field": field, "quote": q})

    min_age = max_age = None
    m_range = re.search(r"\b(?:aged?|between)\s+(\d{2})\s*(?:-|to|and)\s*(\d{2})\s*(?:years?)?\b", low)
    if m_range:
        a, b = int(m_range.group(1)), int(m_range.group(2))
        if 15 <= a < b <= 65:
            min_age, max_age = a, b
            add_quote("age_range", m_range)
    if max_age is None:
        m_max = re.search(r"\b(?:under|below|younger than|maximum age(?: of)?|not older than|up to)\s+(\d{2})\s*(?:years?)?\b", low)
        if m_max and 18 <= int(m_max.group(1)) <= 65:
            max_age = int(m_max.group(1))
            add_quote("max_age", m_max)
    if min_age is None:
        m_min = re.search(r"\b(?:at least|minimum age(?: of)?|aged)\s+(\d{2})\s*(?:years?)?\b", low)
        if m_min and 15 <= int(m_min.group(1)) <= 50:
            min_age = int(m_min.group(1))
            add_quote("min_age", m_min)

    min_gpa = None
    m_gpa_pct = re.search(r"(?:gpa|grade|average)[^.]{0,30}?(\d{2}(?:\.\d+)?)\s*%", low)
    if m_gpa_pct:
        val = float(m_gpa_pct.group(1))
        if 50.0 <= val <= 100.0:
            min_gpa = round(val, 2)
            add_quote("min_gpa_percent", m_gpa_pct)
    else:
        m_gpa_4 = re.search(r"(?:gpa|cgpa)[^.]{0,25}?([234]\.\d{1,2})\s*(?:/|out of)\s*4(?:\.0)?", low)
        if m_gpa_4:
            val = float(m_gpa_4.group(1))
            if 2.0 <= val <= 4.0:
                min_gpa = round((val / 4.0) * 100.0, 2)
                add_quote("min_gpa_percent", m_gpa_4)

    english_policy = "varies"
    min_ielts = None
    m_ielts = re.search(r"\bielts\b[^.]{0,25}?([45678]\.\d|[5678])\b", low)
    if m_ielts:
        min_ielts = float(m_ielts.group(1))
        add_quote("min_ielts_score", m_ielts)

    m_no_eng = re.search(r"(?:no ielts|ielts is not required|without ielts|no english test required)", low)
    m_moi = re.search(r"(?:medium of instruction|moi\b|english[- ]taught degree)", low)
    m_waived = re.search(r"(?:waived at application|english test.{0,20}waived)", low)
    if m_no_eng:
        english_policy = "not_required"
        add_quote("english_test_policy", m_no_eng)
    elif m_moi:
        english_policy = "moi_accepted"
        add_quote("english_test_policy", m_moi)
    elif m_waived:
        english_policy = "waived_at_application"
        add_quote("english_test_policy", m_waived)
    elif m_ielts or "ielts required" in low or "ielts or toefl" in low:
        english_policy = "ielts_required"
        if not m_ielts:
            m_ir = re.search(r"ielts\s+(?:is\s+)?required|ielts\s+or\s+toefl", low)
            add_quote("english_test_policy", m_ir)
    elif "toefl required" in low:
        english_policy = "toefl_required"

    target_degrees: list[str] = []
    for deg, kws in [
        ("bachelor", ("bachelor", "undergraduate")),
        ("master", ("master", "msc", "ma ", "mba", "postgraduate")),
        ("phd", ("phd", "doctoral", "doctorate")),
        ("postdoc", ("postdoc", "postdoctoral")),
    ]:
        if any(k in low for k in kws):
            target_degrees.append(deg)
    if not target_degrees:
        target_degrees = ["open_any"]

    allowed_current: list[str] = []
    if any(k in low for k in ("hold a bachelor", "bachelor's degree", "undergraduate degree")):
        allowed_current.append("bachelor")
    if any(k in low for k in ("hold a master", "master's degree")):
        allowed_current.append("master")
    if any(k in low for k in ("high school", "secondary school")):
        allowed_current.append("high_school")
    if not allowed_current:
        allowed_current = ["open_any"]

    tuition_pct = None
    m_full = re.search(r"\b(full(?:y)?[- ]funded|100%\s*tuition|full tuition(?: waiver| coverage)?)\b", low)
    m_part = re.search(r"(\d{2})%\s*tuition", low)
    if m_full:
        tuition_pct = 100
        add_quote("tuition_pct", m_full)
    elif m_part:
        tuition_pct = int(m_part.group(1))
        add_quote("tuition_pct", m_part)

    monthly_stipend_usd = None
    m_stipend = re.search(r"(?:usd|\$|€|eur|£|gbp)\s*([\d,]{3,6})\s*(?:per\s*month|/\s*month|monthly)", low)
    if not m_stipend:
        m_stipend = re.search(r"([\d,]{3,6})\s*(?:usd|eur|gbp)\s*(?:per\s*month|/\s*month|monthly)", low)
    if m_stipend:
        raw_num = int(m_stipend.group(1).replace(",", ""))
        if 100 <= raw_num <= 15000:
            monthly_stipend_usd = raw_num
            add_quote("monthly_stipend_usd", m_stipend)

    flights_covered = bool(re.search(r"\b(round[- ]trip|airfare|flight tickets?|travel allowance|economy class travel)\b", low))
    housing_covered = bool(re.search(r"\b(accommodation|housing|dormitory|lodging|living allowance)\b", low))
    visa_covered = bool(re.search(r"\b(visa fee|visa expenses|visa support|residence permit fee)\b", low))
    health_covered = bool(re.search(r"\b(health insurance|medical insurance)\b", low))
    req_docs = [doc for doc, kws in DOC_PATTERNS if any(k in low for k in kws)]

    allow_iso2 = ["ALL"] if any(k in low for k in ("all nationalities", "worldwide", "international students", "any country", "global")) else ["VERIFY"]
    if "egypt" in low and "EG" not in allow_iso2:
        allow_iso2 = ["EG"] if allow_iso2 == ["VERIFY"] else allow_iso2
    deny_iso2: list[str] = []

    populated_signals = sum([
        min_age is not None or max_age is not None,
        min_gpa is not None,
        english_policy != "varies",
        tuition_pct is not None,
        monthly_stipend_usd is not None,
        flights_covered,
        housing_covered,
        len(req_docs) >= 2,
    ])
    confidence = round(min(0.95, 0.35 + populated_signals * 0.08), 2)
    c_sha = content_sha256 or hashlib.sha256(clean.encode("utf-8")).hexdigest()
    rule_id = hashlib.sha256(f"{slug}|{url}|{cycle_label}".encode("utf-8")).hexdigest()[:20]

    return {
        "rule_id": f"rule_{rule_id}",
        "slug": slug or hashlib.md5(url.encode("utf-8")).hexdigest()[:12],
        "cycle_label": cycle_label,
        "target_url": url,
        "opportunity_name": title,
        "content_sha256": c_sha,
        "eligible_iso2_allow": allow_iso2,
        "eligible_iso2_deny": deny_iso2,
        "min_age": min_age,
        "max_age": max_age,
        "allowed_current_degrees": allowed_current,
        "target_degrees": target_degrees,
        "min_gpa_percent": min_gpa,
        "english_test_policy": english_policy,
        "min_ielts_score": min_ielts,
        "tuition_pct": tuition_pct,
        "monthly_stipend_usd": monthly_stipend_usd,
        "flights_covered": flights_covered,
        "housing_covered": housing_covered,
        "visa_covered": visa_covered,
        "health_insurance_covered": health_covered,
        "required_documents": req_docs,
        "evidence_quotes": quotes,
        "extraction_method": "rule_parser",
        "extraction_confidence": confidence,
        "extracted_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def extract_eligibility_from_html(
    html: str,
    url: str = "",
    title: str = "",
    slug: str = "",
    cycle_label: str = "2026-2027",
) -> dict:
    text = html_to_clean_text(html)
    return extract_eligibility_from_text(text, url=url, title=title, slug=slug, cycle_label=cycle_label)


def refine_with_gemini(rule: dict, page_text: str, api_key: str = "") -> dict:
    key = (api_key or os.getenv("GEMINI_API_KEY", "")).strip()
    if not key or not page_text or len(page_text) < 80:
        return rule

    primary_model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()
    models_to_try = list(dict.fromkeys([primary_model, "gemini-flash-latest"]))
    prompt = (
        "You are a strict scholarship eligibility extraction engine. "
        "Update the baseline JSON using ONLY facts explicitly present in the provided Page Text. "
        "Include verbatim substrings in evidence_quotes for every non-null/non-default claim. "
        "english_test_policy must be one of: not_required, moi_accepted, waived_at_application, ielts_required, toefl_required, varies.\n\n"
        f"Baseline JSON: {json.dumps(rule)}\n\nPage Text:\n{page_text[:12000]}"
    )
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "responseMimeType": "application/json",
            "responseSchema": GEMINI_RESPONSE_SCHEMA,
            "temperature": 0.1,
        },
    }

    for model_name in models_to_try:
        endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={key}"
        for attempt in range(3):
            try:
                resp = requests.post(endpoint, json=payload, timeout=20)
                if resp.status_code == 200:
                    raw_json = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                    parsed = json.loads(raw_json)
                    if isinstance(parsed, dict) and parsed.get("evidence_quotes"):
                        allowed_keys = set(GEMINI_RESPONSE_SCHEMA["properties"].keys())
                        for k, v in parsed.items():
                            if k in allowed_keys and v is not None:
                                rule[k] = v
                        rule["extraction_method"] = "hybrid"
                        rule["extraction_confidence"] = round(
                            max(float(rule.get("extraction_confidence") or 0.5), float(parsed.get("extraction_confidence") or 0.75)),
                            2,
                        )
                    return rule
                if resp.status_code == 404:
                    break
                if resp.status_code in (429, 503):
                    time.sleep(2 ** (attempt + 1))
                    continue
                break
            except Exception:
                time.sleep(1.0)
    return rule


async def _fetch_if_needed(session: aiohttp.ClientSession, sem: asyncio.Semaphore, item: dict) -> tuple[str, str]:
    combined = (item.get("combined_text") or "").strip()
    if combined:
        return combined, item.get("content_sha256") or hashlib.sha256(combined.encode("utf-8")).hexdigest()
    url = (item.get("target_url") or item.get("official_url") or "").strip()
    if not url:
        desc = item.get("description", "")
        return desc, hashlib.sha256(desc.encode("utf-8")).hexdigest()

    async with sem:
        try:
            async with session.get(url, allow_redirects=True, timeout=TIMEOUT_SEC) as resp:
                if resp.status < 400:
                    html = await resp.text(errors="ignore")
                    txt = html_to_clean_text(html)
                    return txt, hashlib.sha256(txt.encode("utf-8")).hexdigest()
        except Exception:
            pass
    desc = f"{item.get('canonical_name', '')} {item.get('org_name', '')} {item.get('category_l1', '')} {item.get('description', '')}".strip()
    return desc, hashlib.sha256(desc.encode("utf-8")).hexdigest()


def load_targets(cache: dict | None = None, pending_slugs: set[str] | None = None) -> list[dict]:
    items_by_url: dict[str, dict] = {}
    for path in (DEEP_CRAWL_NDJSON, CHANGES_NDJSON, ELITE_NDJSON):
        if not path.exists() or path.stat().st_size == 0:
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                u = (obj.get("target_url") or obj.get("official_url") or "").strip()
                if u and u not in items_by_url:
                    items_by_url[u] = obj
            except Exception:
                continue

    if SEED_CSV.exists():
        with SEED_CSV.open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                u = (row.get("official_url") or "").strip()
                if u and u not in items_by_url:
                    items_by_url[u] = row

    cached_slugs = {r.get("slug") for r in (cache or {}).values() if isinstance(r, dict) and r.get("slug")}
    hybrid_slugs = {r.get("slug") for r in (cache or {}).values() if isinstance(r, dict) and r.get("extraction_method") == "hybrid"}

    all_items = list(items_by_url.values())
    # Prioritize pending/unextracted slugs first
    def priority(it: dict) -> tuple[int, int]:
        slug = it.get("slug") or it.get("id", "").removeprefix("ELITE-").lower()
        in_db_pending = 0 if (pending_slugs and slug in pending_slugs) else 1
        not_cached = 0 if slug not in cached_slugs else (1 if slug not in hybrid_slugs else 2)
        return (not_cached, in_db_pending)

    all_items.sort(key=priority)
    limit = MAX_RECORDS if MAX_RECORDS > 0 else QUEUE_BATCH
    return all_items[:limit]


async def _gather_texts(items: list[dict]) -> list[tuple[dict, str, str]]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiExtractor/9.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        fetched = await asyncio.gather(*[_fetch_if_needed(session, sem, it) for it in items])
    return [(it, txt, sha) for it, (txt, sha) in zip(items, fetched)]


def run_extraction_pipeline(items: list[dict] | None = None, cache_path: Path = CACHE_JSON) -> tuple[list[dict], int]:
    is_custom_items = items is not None
    if not is_custom_items:
        bootstrap_eligibility_cache(cache_path)

    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache: dict[str, dict] = json.loads(cache_path.read_text(encoding="utf-8")) if cache_path.exists() else {}
    pending_slugs = set() if is_custom_items else fetch_pending_slugs_from_supabase(os.getenv("DATABASE_URL", "").strip())
    targets = items if is_custom_items else load_targets(cache=cache, pending_slugs=pending_slugs)
    if not targets:
        return list(cache.values()), len(cache)

    hydrated = asyncio.run(_gather_texts(targets))
    batch_rules: list[dict] = []
    cache_hits = 0
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
    gemini_calls = 0
    max_gemini_per_run = int(os.getenv("MAX_GEMINI_CALLS_PER_RUN", "45"))

    for it, txt, sha in hydrated:
        url = (it.get("target_url") or it.get("official_url") or "").strip()
        title = it.get("canonical_name") or it.get("opportunity_name") or ""
        slug = it.get("slug") or it.get("id", "").removeprefix("ELITE-").lower()
        cache_key = f"{slug}::{sha}" if slug else sha
        existing = cache.get(cache_key) or cache.get(sha)
        if existing and existing.get("slug") == slug and (existing.get("extraction_method") == "hybrid" or not gemini_key or gemini_calls >= max_gemini_per_run):
            cached_rule = dict(existing)
            cached_rule["cache_hit"] = True
            batch_rules.append(cached_rule)
            cache_hits += 1
            continue

        rule = extract_eligibility_from_text(txt, url=url, title=title, slug=slug, content_sha256=sha)
        if gemini_key and gemini_calls < max_gemini_per_run and len(txt) >= 120:
            rule = refine_with_gemini(rule, txt, api_key=gemini_key)
            gemini_calls += 1
            time.sleep(0.5)

        rule["cache_hit"] = False
        cache[cache_key] = rule
        batch_rules.append(rule)

    cache_path.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")

    if is_custom_items:
        return batch_rules, cache_hits

    # Monotonically emit all cached + newly extracted rules deduplicated by slug
    by_slug: dict[str, dict] = {}
    for r in cache.values():
        if isinstance(r, dict) and r.get("slug"):
            prev = by_slug.get(r["slug"])
            if not prev or r.get("extraction_confidence", 0) >= prev.get("extraction_confidence", 0):
                by_slug[r["slug"]] = r
    return list(by_slug.values()), cache_hits


def main() -> None:
    rules, cache_hits = run_extraction_pipeline()
    OUT_RULES_NDJSON.parent.mkdir(parents=True, exist_ok=True)
    with OUT_RULES_NDJSON.open("w", encoding="utf-8") as fh:
        for r in rules:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    hybrid_cnt = sum(1 for r in rules if r.get("extraction_method") == "hybrid")
    print(f"[extractor-v9] Total rules={len(rules)} (cache_hits={cache_hits}, hybrid_llm={hybrid_cnt}) -> {OUT_RULES_NDJSON}")


if __name__ == "__main__":
    main()
