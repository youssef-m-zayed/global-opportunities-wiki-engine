"""Layer 2 (v7): Deep Full-Page Structured Eligibility & Benefit Extractor ($0 Hybrid)."""
import asyncio
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
import aiohttp
import requests
from bs4 import BeautifulSoup

CHANGES_NDJSON = Path(os.getenv("LONGTAIL_CHANGES_NDJSON", "data/out/longtail_changes.ndjson"))
ELITE_NDJSON = Path(os.getenv("ELITE_RAW_NDJSON", "data/raw/layer2_longtail_elite.ndjson"))
OUT_RULES_NDJSON = Path(os.getenv("V7_RULES_NDJSON", "data/out/v7_eligibility_rules.ndjson"))
CONCURRENCY = int(os.getenv("EXTRACTOR_CONCURRENCY", "12"))
TIMEOUT_SEC = int(os.getenv("EXTRACTOR_TIMEOUT_SEC", "15"))
MAX_RECORDS = int(os.getenv("EXTRACTOR_MAX_RECORDS", "0"))  # 0 = all
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()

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
) -> dict:
    clean = re.sub(r"\s+", " ", text or "").strip()
    low = clean.lower()
    quotes: list[dict] = []

    def add_quote(field: str, match_obj: re.Match | None) -> None:
        if match_obj and len(quotes) < 16:
            q = _snippet(clean, match_obj.start(), match_obj.end())
            if q:
                quotes.append({"field": field, "quote": q})

    # 1. Age bounds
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

    # 2. GPA percent (direct % or /4.0 scale)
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

    # 3. English test policy & min IELTS score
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

    # 4. Degrees (current vs target)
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

    # 5. Financials & benefits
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

    # 6. Required documents
    req_docs = [doc for doc, kws in DOC_PATTERNS if any(k in low for k in kws)]

    # 7. Eligibility ISO2 allow/deny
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

    rule_id = hashlib.sha256(f"{slug}|{url}|{cycle_label}".encode("utf-8")).hexdigest()[:20]
    return {
        "rule_id": f"rule_{rule_id}",
        "slug": slug or hashlib.md5(url.encode("utf-8")).hexdigest()[:12],
        "cycle_label": cycle_label,
        "target_url": url,
        "opportunity_name": title,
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


def refine_with_gemini(rule: dict, page_text: str) -> dict:
    if not GEMINI_API_KEY or not page_text:
        return rule
    endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_API_KEY}"
    prompt = (
        "Extract structured scholarship eligibility JSON from the text below. "
        "Only update fields that are explicitly supported by verbatim quotes in evidence_quotes. "
        f"Baseline JSON: {json.dumps(rule)}\n\nPage Text:\n{page_text[:10000]}"
    )
    try:
        resp = requests.post(
            endpoint,
            json={
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": {"responseMimeType": "application/json"},
            },
            timeout=25,
        )
        if resp.status_code == 200:
            raw_json = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict) and parsed.get("evidence_quotes"):
                rule.update({k: v for k, v in parsed.items() if k in rule and v is not None})
                rule["extraction_method"] = "hybrid"
    except Exception:
        pass
    return rule


async def _fetch_and_extract(session: aiohttp.ClientSession, sem: asyncio.Semaphore, item: dict) -> dict:
    url = (item.get("target_url") or item.get("official_url") or "").strip()
    title = item.get("canonical_name") or item.get("opportunity_name") or ""
    slug = item.get("slug") or (item.get("id", "").removeprefix("ELITE-").lower())
    if not url:
        return extract_eligibility_from_text(item.get("description", ""), url="", title=title, slug=slug)

    async with sem:
        try:
            async with session.get(url, allow_redirects=True, timeout=TIMEOUT_SEC) as resp:
                if resp.status < 400:
                    html = await resp.text(errors="ignore")
                    text = html_to_clean_text(html)
                    rule = extract_eligibility_from_text(text, url=url, title=title, slug=slug)
                    return refine_with_gemini(rule, text)
        except Exception:
            pass
    return extract_eligibility_from_text(item.get("description", ""), url=url, title=title, slug=slug)


def load_targets() -> list[dict]:
    items: list[dict] = []
    seen_urls: set[str] = set()
    for path in (CHANGES_NDJSON, ELITE_NDJSON):
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                u = (obj.get("target_url") or obj.get("official_url") or "").strip()
                if u and u not in seen_urls:
                    seen_urls.add(u)
                    items.append(obj)
            except Exception:
                continue
    return items[:MAX_RECORDS] if MAX_RECORDS > 0 else items


async def run_extractor_async(items: list[dict]) -> list[dict]:
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "GlobalOpportunitiesWikiExtractor/7.0 (+https://github.com/youssef-m-zayed/global-opportunities-wiki-engine)"}
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=False)
    async with aiohttp.ClientSession(headers=headers, connector=connector) as session:
        return await asyncio.gather(*[_fetch_and_extract(session, sem, it) for it in items])


def main() -> None:
    targets = load_targets()
    if not targets:
        print("[extractor-v7] No targets found; writing empty rules file.")
        OUT_RULES_NDJSON.parent.mkdir(parents=True, exist_ok=True)
        OUT_RULES_NDJSON.write_text("", encoding="utf-8")
        return

    rules = asyncio.run(run_extractor_async(targets))
    OUT_RULES_NDJSON.parent.mkdir(parents=True, exist_ok=True)
    with OUT_RULES_NDJSON.open("w", encoding="utf-8") as fh:
        for r in rules:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"[extractor-v7] Extracted {len(rules)} eligibility rule records -> {OUT_RULES_NDJSON}")


if __name__ == "__main__":
    main()
