"""Layer 4: Zero-LLM 10,000 rec/s Classifier, SimHash Near-Dedup & Trust Scorer ($0)."""
import hashlib
import re
from urllib.parse import urlparse

TRACK_RULES = [
    ("degree_scholarship", ("scholarship", "bachelor", "master", "phd", "doctoral", "tuition", "stipend", "undergraduate", "postgraduate")),
    ("fellowship", ("fellowship", "exchange", "summer school", "visiting student", "leadership program", "residency")),
    ("startup_grant", ("incubator", "accelerator", "seed funding", "startup", "venture", "entrepreneur", "microgrant", "monetarygrant")),
    ("hackathon_competition", ("hackathon", "competition", "olympiad", "challenge", "prize", "contest")),
    ("free_course", ("course", "certification", "mooc", "bootcamp", "opencourseware", "training", "academy")),
    ("volunteering", ("volunteer", "solidarity corps", "civic service", "humanitarian")),
    ("internship", ("internship", "intern ", "summer 2027", "new grad", "apprenticeship", "ausbildung")),
    ("clinical_trial", ("clinical trial", "clinicaltrials.gov", "recruiting", "nct0")),
    ("research_grant", ("horizon europe", "nih ", "nsf ", "ukri", "research grant", "federal grant", "cordis")),
]

HIGH_TRUST_TLDS = (".gov", ".edu", ".int", ".europa.eu", ".un.org", ".ac.uk", ".ac.jp", ".edu.eg", ".gov.eg")


def normalize_text(text: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", (text or "").lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def compute_simhash64(text: str) -> str:
    """Deterministic 64-bit SimHash for cross-site near-duplicate collapsing."""
    tokens = normalize_text(text).split()
    if not tokens:
        return "0000000000000000"
    v = [0] * 64
    for tok in tokens:
        h = int(hashlib.md5(tok.encode("utf-8")).hexdigest()[:16], 16)
        for i in range(64):
            v[i] += 1 if (h & (1 << i)) else -1
    fingerprint = 0
    for i in range(64):
        if v[i] > 0:
            fingerprint |= 1 << i
    return f"{fingerprint:016x}"


def classify_track(title: str, description: str = "", existing_track: str = "") -> str:
    if existing_track and existing_track not in ("other", "unknown", "web_crawl"):
        return existing_track
    blob = f"{title} {description}".lower()
    for track_name, keywords in TRACK_RULES:
        if any(kw in blob for kw in keywords):
            return track_name
    return existing_track or "general_opportunity"


def score_domain_trust(url: str, base_trust: int = 70) -> int:
    try:
        host = urlparse(url).netloc.lower()
    except Exception:
        return base_trust
    if any(host.endswith(tld) or tld in host for tld in HIGH_TRUST_TLDS):
        return max(base_trust, 98)
    if host.endswith(".org"):
        return max(base_trust, 85)
    return base_trust


def infer_funding_level(text: str, existing: str = "") -> str:
    if existing and existing.lower() not in ("varies", "unknown", "", "see official portal", "see official page"):
        return existing
    low = (text or "").lower()
    if any(k in low for k in ("fully funded", "full funding", "100% tuition", "full scholarship", "full-ride")):
        return "full_scholarship"
    if any(k in low for k in ("stipend", "salary", "paid", "grant", "seed", "$")):
        return "funded_or_paid"
    if "free" in low or "no fee" in low:
        return "free_program"
    return "Varies"


def enrich_record(rec: dict) -> dict:
    title = rec.get("opportunity_name") or ""
    desc = rec.get("description") or ""
    url = rec.get("official_url") or ""
    rec["track"] = classify_track(title, desc, rec.get("track", ""))
    rec["funding"] = infer_funding_level(f"{title} {desc}", rec.get("funding", ""))
    rec["source_trust"] = score_domain_trust(url, int(rec.get("source_trust") or 70))
    rec["simhash64"] = compute_simhash64(f"{title} {rec.get('iso2', '')} {rec.get('track', '')}")
    return rec
