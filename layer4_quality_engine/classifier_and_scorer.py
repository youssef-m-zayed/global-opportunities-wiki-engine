"""Layer 4 (v6): Zero-LLM 10,000 rec/s Sovereign 30-Column Taxonomy, Lifecycle & Ranking Engine ($0)."""
import hashlib
import re
from datetime import date, datetime, timezone
from urllib.parse import urlparse
from layer2_deep_extractor.official_url_unwrapper import classify_provenance_tier

TRACK_RULES = [
    ("degree_scholarship", ("scholarship", "bachelor", "master", "phd", "doctoral", "tuition", "stipend", "undergraduate", "postgraduate", "bursary")),
    ("fellowship", ("fellowship", "exchange", "summer school", "visiting student", "leadership program", "residency", "erasmus")),
    ("startup_grant", ("incubator", "accelerator", "seed funding", "startup", "venture", "entrepreneur", "microgrant", "monetarygrant")),
    ("competition_hackathon", ("hackathon", "competition", "olympiad", "challenge", "prize", "contest", "devpost")),
    ("free_course", ("course", "certification", "mooc", "bootcamp", "opencourseware", "training", "academy", "workshop")),
    ("volunteering", ("volunteer", "solidarity corps", "civic service", "humanitarian")),
    ("remote_job_internship", ("internship", "intern ", "summer 2027", "new grad", "apprenticeship", "ausbildung", "remote role", "salaried")),
    ("clinical_research_graph", ("clinical trial", "clinicaltrials.gov", "recruiting", "nct0")),
    ("research_grant", ("horizon europe", "nih ", "nsf ", "ukri", "research grant", "federal grant", "cordis")),
]

CATEGORY_L1_MAP = {
    "scholarships": "scholarships",
    "fellowships_exchanges": "fellowships_exchanges",
    "grants_funding": "grants_funding",
    "jobs_internships": "jobs_internships",
    "hackathons_competitions": "hackathons_competitions",
    "volunteering_humanitarian": "volunteering_humanitarian",
    "courses_training": "courses_training",
    "research_clinical": "research_clinical",
    "funder_graph": "funder_graph",
    "degree_scholarship": "scholarships",
    "scholarship_fellowship": "scholarships",
    "fellowship": "fellowships_exchanges",
    "leadership_fellowship": "fellowships_exchanges",
    "youth_mobility": "fellowships_exchanges",
    "competition_startup": "grants_funding",
    "eu_grant_erasmus_horizon": "grants_funding",
    "startup_grant": "grants_funding",
    "research_grant": "grants_funding",
    "federal_grant": "grants_funding",
    "competition_hackathon": "hackathons_competitions",
    "hackathon_competition": "hackathons_competitions",
    "remote_job_internship": "jobs_internships",
    "eu_job_internship": "jobs_internships",
    "internship": "jobs_internships",
    "humanitarian_job": "volunteering_humanitarian",
    "humanitarian_training": "courses_training",
    "volunteering": "volunteering_humanitarian",
    "free_course": "courses_training",
    "clinical_trial": "research_clinical",
    "clinical_research_graph": "research_clinical",
    "research_funder_graph": "funder_graph",
    "funder_and_aid_graph": "funder_graph",
}

FIELD_RULES = [
    ("medical_nursing", ("health", "medical", "medicine", "nursing", "clinical", "biomed", "public health", "hospital", "pharma", "biology", "biochem", "nih")),
    ("ai_computer_science", ("ai ", "artificial intelligence", "machine learning", "software", "computer science", "data science", "cyber", "cloud", "developer", "coding", "python", "hackathon")),
    ("engineering", ("engineering", "robotics", "aerospace", "mechanical", "electrical", "civil", "energy", "renewable", "hardware")),
    ("business_startups", ("business", "startup", "entrepreneur", "finance", "economics", "management", "mba", "marketing", "venture", "accelerator")),
    ("sciences", ("physics", "chemistry", "mathematics", "climate", "environment", "earth", "space", "astronomy", "geospatial", "nsf")),
    ("social_impact_law", ("humanitarian", "policy", "law", "human rights", "development", "education", "diplomacy", "un ", "ngo", "sustainability", "youth")),
    ("humanities_arts", ("arts", "design", "journalism", "media", "film", "literature", "history", "culture", "architecture")),
]

EDU_RULES = [
    ("high_school", ("high school", "secondary", "pre-college", "pre-university", "grade 12", "teen")),
    ("undergraduate", ("undergraduate", "bachelor", "bsc", "ba ", "college student", "university student")),
    ("master", ("master", "msc", "ma ", "mba", "graduate student", "postgraduate")),
    ("phd", ("phd", "doctoral", "doctorate", "dphil")),
    ("postdoc", ("postdoc", "post-doc", "postdoctoral")),
    ("professional", ("early career", "mid-career", "professional", "founder", "engineer", "senior", "manager", "salaried")),
]

HIGH_TRUST_TLDS = (".gov", ".edu", ".int", ".europa.eu", ".un.org", ".ac.uk", ".ac.jp", ".edu.eg", ".gov.eg", "worldbank.org", "nih.gov", "nsf.gov", "ukri.org")
ISO_DATE_RE = re.compile(r"((?:19|20)\d{2})[-/](\d{1,2})[-/](\d{1,2})")
MMDDYYYY_RE = re.compile(r"^(\d{2})(\d{2})((?:19|20)\d{2})$")
MDY_SLASH_RE = re.compile(r"^(\d{1,2})[-/](\d{1,2})[-/]((?:19|20)\d{2})$")

COUNTRY_TO_ISO2 = {
    "afghanistan": "AF", "albania": "AL", "algeria": "DZ", "argentina": "AR",
    "armenia": "AM", "australia": "AU", "austria": "AT", "azerbaijan": "AZ",
    "bahrain": "BH", "bangladesh": "BD", "belarus": "BY", "belgium": "BE",
    "bolivia": "BO", "bosnia and herzegovina": "BA", "botswana": "BW", "brazil": "BR",
    "bulgaria": "BG", "cambodia": "KH", "cameroon": "CM", "canada": "CA",
    "chile": "CL", "china": "CN", "colombia": "CO", "costa rica": "CR",
    "croatia": "HR", "cuba": "CU", "cyprus": "CY", "czech republic": "CZ",
    "czechia": "CZ", "denmark": "DK", "dominican republic": "DO", "ecuador": "EC",
    "egypt": "EG", "estonia": "EE", "ethiopia": "ET", "finland": "FI",
    "france": "FR", "georgia": "GE", "germany": "DE", "ghana": "GH",
    "greece": "GR", "guatemala": "GT", "hong kong": "HK", "hungary": "HU",
    "iceland": "IS", "india": "IN", "indonesia": "ID", "iran": "IR",
    "iraq": "IQ", "ireland": "IE", "israel": "IL", "italy": "IT",
    "jamaica": "JM", "japan": "JP", "jordan": "JO", "kazakhstan": "KZ",
    "kenya": "KE", "kuwait": "KW", "kyrgyzstan": "KG", "latvia": "LV",
    "lebanon": "LB", "libya": "LY", "lithuania": "LT", "luxembourg": "LU",
    "malaysia": "MY", "malta": "MT", "mexico": "MX", "moldova": "MD",
    "mongolia": "MN", "morocco": "MA", "mozambique": "MZ", "myanmar": "MM",
    "namibia": "NA", "nepal": "NP", "netherlands": "NL", "the netherlands": "NL",
    "new zealand": "NZ", "nicaragua": "NI", "nigeria": "NG", "north macedonia": "MK",
    "norway": "NO", "oman": "OM", "pakistan": "PK", "palestine": "PS",
    "panama": "PA", "paraguay": "PY", "peru": "PE", "philippines": "PH",
    "poland": "PL", "portugal": "PT", "qatar": "QA", "romania": "RO",
    "russia": "RU", "russian federation": "RU", "rwanda": "RW", "saudi arabia": "SA",
    "senegal": "SN", "serbia": "RS", "singapore": "SG", "slovakia": "SK",
    "slovenia": "SI", "somalia": "SO", "south africa": "ZA", "south korea": "KR",
    "republic of korea": "KR", "korea": "KR", "spain": "ES", "sri lanka": "LK",
    "sudan": "SD", "sweden": "SE", "switzerland": "CH", "syria": "SY",
    "taiwan": "TW", "tajikistan": "TJ", "tanzania": "TZ", "thailand": "TH",
    "tunisia": "TN", "turkey": "TR", "turkiye": "TR", "türkiye": "TR",
    "uganda": "UG", "ukraine": "UA", "united arab emirates": "AE", "uae": "AE",
    "united kingdom": "GB", "uk": "GB", "great britain": "GB", "england": "GB",
    "united states": "US", "united states of america": "US", "usa": "US",
    "uruguay": "UY", "uzbekistan": "UZ", "venezuela": "VE", "vietnam": "VN",
    "viet nam": "VN", "yemen": "YE", "zambia": "ZM", "zimbabwe": "ZW",
    "european union": "EU", "europe": "EU",
}
VALID_ISO2_CODES = set(COUNTRY_TO_ISO2.values())


def normalize_iso2(country: str, iso2: str = "") -> str:
    code = (iso2 or "").strip().upper()[:2]
    if len(code) == 2 and code.isalpha() and code != "XX":
        return code
    raw_country = (country or "").strip()
    if len(raw_country) == 2 and raw_country.upper() in VALID_ISO2_CODES:
        return raw_country.upper()
    cleaned = re.sub(r"\([^)]*\)", "", raw_country).strip().lower()
    if cleaned in COUNTRY_TO_ISO2:
        return COUNTRY_TO_ISO2[cleaned]
    for name, cc in COUNTRY_TO_ISO2.items():
        if name in cleaned:
            return cc
    return "XX"


def normalize_text(text: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", (text or "").lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def extract_domain(url: str) -> str:
    try:
        return urlparse(url).netloc.lower().removeprefix("www.")
    except Exception:
        return ""


def compute_simhash64(text: str) -> str:
    tokens = normalize_text(text).split()
    if not tokens:
        return "0000000000000000"
    v = [0] * 64
    for tok in tokens:
        h = int(hashlib.md5(tok.encode("utf-8")).hexdigest()[:16], 16)
        for i in range(64):
            v[i] += 1 if (h & (1 << i)) else -1
    fp = 0
    for i in range(64):
        if v[i] > 0:
            fp |= 1 << i
    return f"{fp:016x}"


def infer_source_provider(source_id: str, url: str) -> str:
    sid = (source_id or "").upper()
    prefixes = [
        ("GRANTS", "grants_gov"),
        ("EU-SEDIA", "eu_funding_tenders"),
        ("CORDIS", "cordis_eu"),
        ("WB-", "world_bank"),
        ("DEVPOST", "devpost"),
        ("REMOTIVE", "remotive"),
        ("REMOTEOK", "remoteok"),
        ("JOBICY", "jobicy"),
        ("ARBEIT", "arbeitnow"),
        ("RW", "reliefweb"),
        ("UKRI", "ukri_gtr"),
        ("NIH", "nih_reporter"),
        ("NSF", "nsf_awards"),
        ("NCT", "clinical_trials"),
        ("CT-", "clinical_trials"),
        ("IATI", "iati_datastore"),
        ("OA-", "openalex"),
        ("SIMPLIFY", "simplify_jobs"),
        ("SITEMAP", "sitemap_crawler"),
        ("CC-", "common_crawl"),
    ]
    for pfx, prov in prefixes:
        if sid.startswith(pfx):
            return prov
    dom = extract_domain(url)
    return dom.split(".")[0] if dom else "web_discovery"


def classify_track(title: str, description: str = "", existing_track: str = "") -> str:
    if existing_track and existing_track not in ("other", "unknown", "web_crawl", "general_opportunity"):
        return existing_track
    blob = f" {title} {description} ".lower()
    for track_name, keywords in TRACK_RULES:
        if any(kw in blob for kw in keywords):
            return track_name
    return existing_track or "general_opportunity"


CLINICAL_URL_OR_PROVIDER_RE = re.compile(r"(clinicaltrials\.gov|\bnct0\d{5,})", re.I)
CLINICAL_STUDY_TITLE_RE = re.compile(
    r"(?:\b(randomized\s+(?:controlled\s+)?trial|phase\s+(?:i{1,3}|iv|[1-4])(?:\s*/\s*(?:i{1,3}|iv|[1-4]))?|clinical\s+trial|placebo|cohort\s+study|double[- ]blind)\b"
    r"|^(?:evaluation\s+of|comparing(?:\s+of)?|comparison\s+of|efficacy\s+of|safety\s+of|effect\s+of)\b)",
    re.I,
)
EXPLICIT_AWARD_RE = re.compile(r"\b(fellowship|fellowships|scholarship|scholarships|bursary|tuition waiver|grant funding award)\b", re.I)
MILITARY_DOMESTIC_RE = re.compile(
    r"\b(naval medical research|naval research|department of defense|u\.?s\.?\s+army|army research|air force research|darpa|\bdod\b|"
    r"us citizens only|u\.?s\.?\s+citizens only|citizens of the united states only|for u\.?s\.?\s+nationals only|"
    r"domestic applicants only|u\.?s\.?\s+residents only|federal defense contract)\b",
    re.I,
)
DOMESTIC_ONLY_TEXT_RE = re.compile(
    r"\b(?:only|restricted to|limited to)\s+(?:u\.?s\.?|american|canadian|uk|british|eu|domestic)\s+(?:citizens|residents|nationals|entities)\b",
    re.I,
)

SCHOLARSHIP_TITLE_RE = re.compile(r"\b(scholarship|scholarships|bursary|tuition waiver|undergraduate|master|doctoral|phd funding)\b", re.I)
FELLOWSHIP_TITLE_RE = re.compile(r"\b(fellowship|fellowships|exchange|erasmus|summer school|residency|visiting)\b", re.I)
COURSE_TITLE_RE = re.compile(r"\b(course|courses|mooc|opencourseware|bootcamp|certification|training|academy)\b", re.I)
VOLUNTEER_TITLE_RE = re.compile(r"\b(volunteer|volunteering|solidarity corps|civic service|unv)\b", re.I)
HACKATHON_TITLE_RE = re.compile(r"\b(hackathon|hackathons|olympiad|challenge|prize competition)\b", re.I)


def is_clinical_trial_record(
    title: str,
    description: str = "",
    url: str = "",
    source_provider: str = "",
    track: str = "",
) -> bool:
    """Strictly detect ClinicalTrials / interventional study listings for quarantine."""
    if (source_provider or "").lower() == "clinical_trials":
        return True
    if (track or "").lower() in ("clinical_trial", "clinical_research_graph"):
        return True
    blob = f"{title or ''} {description or ''} {url or ''}"
    if CLINICAL_URL_OR_PROVIDER_RE.search(blob):
        return True
    if CLINICAL_STUDY_TITLE_RE.search(f"{title or ''} {description or ''}") and not EXPLICIT_AWARD_RE.search(title or ""):
        return True
    return False


def is_restricted_domestic(
    title: str,
    description: str = "",
    country: str = "",
    url: str = "",
    source_provider: str = "",
    eligible_nationalities: str = "",
) -> bool:
    """Detect US military/DoD contracts and strictly domestic-citizen grants."""
    blob = f"{title or ''} {description or ''}"
    if MILITARY_DOMESTIC_RE.search(blob):
        return True
    low = blob.lower()
    if DOMESTIC_ONLY_TEXT_RE.search(blob) and "egypt" not in low and "all nationalities" not in low and "international" not in low:
        return True
    nat = (eligible_nationalities or "").upper()
    if nat == "US" and "ALL" not in nat:
        return True
    return False


def classify_opportunity_type(cat_l1: str, is_clinical: bool = False, restricted_dom: bool = False) -> str:
    if is_clinical:
        return "clinical_trial"
    if restricted_dom and cat_l1 == "grants_funding":
        return "domestic_grant"
    return {
        "scholarships": "scholarship",
        "fellowships_exchanges": "fellowship",
        "courses_training": "course",
        "hackathons_competitions": "hackathon",
        "volunteering_humanitarian": "volunteering",
        "jobs_internships": "job_internship",
        "research_clinical": "clinical_research",
        "funder_graph": "funder_graph",
    }.get(cat_l1, "grant")


def normalize_egypt_eligible(
    raw_egypt: str,
    restricted_dom: bool,
    eligible_nationalities: str,
    iso2: str,
    blob: str,
) -> str:
    if restricted_dom:
        return "No"
    raw = (raw_egypt or "").strip().lower()
    low = (blob or "").lower()
    if raw == "no" or (DOMESTIC_ONLY_TEXT_RE.search(blob or "") and "egypt" not in low and "all nationalities" not in low):
        return "No"
    if raw == "yes" or (iso2 or "").upper() == "EG":
        return "Yes"
    nat_tokens = {t.strip().upper() for t in (eligible_nationalities or "").split("|") if t.strip()}
    if nat_tokens & {"ALL", "EG", "MENA", "GLOBAL"}:
        return "Yes"
    if any(k in low for k in ("worldwide", "all nationalities", "open to all nationalities", "students from egypt", "egyptian")):
        return "Yes"
    return "Verify"


def classify_category_l1(
    track: str,
    title: str = "",
    description: str = "",
    url: str = "",
    source_provider: str = "",
) -> str:
    if track in ("research_funder_graph", "funder_and_aid_graph", "funder_graph"):
        return "funder_graph"
    if is_clinical_trial_record(title, description, url, source_provider, track):
        return "research_clinical"

    blob = f"{title or ''} {description or ''}"
    if SCHOLARSHIP_TITLE_RE.search(blob):
        return "scholarships"
    if FELLOWSHIP_TITLE_RE.search(blob):
        return "fellowships_exchanges"
    if COURSE_TITLE_RE.search(blob):
        return "courses_training"
    if VOLUNTEER_TITLE_RE.search(blob):
        return "volunteering_humanitarian"
    if HACKATHON_TITLE_RE.search(blob):
        return "hackathons_competitions"

    if track in CATEGORY_L1_MAP:
        return CATEGORY_L1_MAP[track]
    low = blob.lower()
    if "intern" in low or "job" in low or "engineer" in low:
        return "jobs_internships"
    return "grants_funding"


def classify_fields(blob: str) -> str:
    low = f" {blob} ".lower()
    matched = [name for name, kws in FIELD_RULES if any(kw in low for kw in kws)]
    return "|".join(matched[:3]) if matched else "all_fields"


def classify_education(blob: str, category_l1: str) -> str:
    low = f" {blob} ".lower()
    matched = [name for name, kws in EDU_RULES if any(kw in low for kw in kws)]
    if matched:
        return "|".join(matched[:3])
    if category_l1 == "jobs_internships":
        return "undergraduate|professional"
    return "open_any"


def classify_funding_type(text: str, existing: str = "") -> str:
    low = f"{text} {existing}".lower()
    if any(k in low for k in ("fully funded", "full funding", "100% tuition", "full scholarship", "full-ride", "full_scholarship")):
        return "fully_funded"
    if any(k in low for k in ("salaried", "salary", "paid", "stipend")):
        return "paid_salaried"
    if any(k in low for k in ("prize", "cash", "award", "bounty")):
        return "prize_cash"
    if any(k in low for k in ("grant", "horizon", "erasmus", "world bank", "nih", "nsf", "ukri", "seed")):
        return "research_grant"
    if any(k in low for k in ("partial", "tuition waiver", "discount")):
        return "partial_funded"
    if any(k in low for k in ("free", "no fee", "$0")):
        return "free_program"
    return "varies"


def classify_delivery_mode(country: str, blob: str) -> str:
    low = f"{country} {blob}".lower()
    if "hybrid" in low:
        return "hybrid"
    if any(k in low for k in ("online", "remote", "virtual", "anywhere", "worldwide")):
        return "remote_online"
    return "in_person"


def parse_deadline_lifecycle(deadline_str: str) -> tuple[str | None, int | None, str]:
    raw = (deadline_str or "").strip()
    if not raw or any(k in raw.lower() for k in ("rolling", "ongoing", "open", "check", "varies")):
        return None, None, "rolling"
    y = mo = d = None
    m_mmdd = MMDDYYYY_RE.match(raw)
    if m_mmdd:
        mo, d, y = int(m_mmdd.group(1)), int(m_mmdd.group(2)), int(m_mmdd.group(3))
    else:
        m_iso = ISO_DATE_RE.search(raw)
        if m_iso:
            y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
        else:
            m_mdy = MDY_SLASH_RE.match(raw)
            if m_mdy:
                mo, d, y = int(m_mdy.group(1)), int(m_mdy.group(2)), int(m_mdy.group(3))
    if y is None:
        return None, None, "open"
    try:
        dt = date(y, mo, d)
        today = datetime.now(timezone.utc).date()
        delta = (dt - today).days
        if delta < 0:
            st = "expired"
        elif delta <= 7:
            st = "closing_7d"
        elif delta <= 30:
            st = "closing_30d"
        else:
            st = "open"
        return dt.isoformat(), delta, st
    except Exception:
        return None, None, "open"


def infer_eligible_nationalities(egypt_eligible: str, iso2: str, region: str, blob: str) -> str:
    low = blob.lower()
    tags: list[str] = []
    if any(k in low for k in ("worldwide", "all nationalities", "global", "anywhere", "international")):
        tags.append("ALL")
    if (egypt_eligible or "").lower() == "yes" or (iso2 or "").upper() == "EG":
        tags.append("EG")
    if any(k in low for k in ("mena", "middle east", "arab", "north africa")):
        tags.append("MENA")
    if "africa" in low or "africa" in (region or "").lower():
        tags.append("AFRICA")
    if (iso2 or "").upper() == "EU" or "europe" in (region or "").lower():
        tags.append("EU")
    return "|".join(dict.fromkeys(tags)) if tags else "VERIFY"


def score_domain_trust(url: str, base_trust: int = 70) -> int:
    host = extract_domain(url)
    if any(host.endswith(tld) or tld in host for tld in HIGH_TRUST_TLDS):
        return max(base_trust, 98)
    if host.endswith(".org"):
        return max(base_trust, 85)
    return base_trust


def compute_opportunity_score(
    trust: int,
    funding_type: str,
    zero_barrier: bool,
    status: str,
    is_clinical: bool = False,
    restricted_domestic: bool = False,
) -> int:
    score = int(trust * 0.5)
    funding_bonus = {
        "fully_funded": 25,
        "paid_salaried": 22,
        "research_grant": 20,
        "prize_cash": 18,
        "free_program": 15,
        "partial_funded": 12,
        "varies": 5,
    }.get(funding_type, 5)
    score += funding_bonus
    if zero_barrier and not is_clinical and not restricted_domestic:
        score += 15
    if status in ("closing_7d", "closing_30d", "open"):
        score += 10
    elif status == "rolling":
        score += 7
    elif status == "expired":
        score = max(10, score - 40)
    score = max(0, min(100, score))
    if is_clinical:
        score = min(score, 65)
    if restricted_domestic:
        score = min(score, 70)
    return score


def enrich_record(rec: dict) -> dict:
    title = (rec.get("opportunity_name") or "").strip()
    desc = (rec.get("description") or "").strip()
    url = (rec.get("official_url") or "").strip()
    country = (rec.get("country") or "Global").strip()
    iso2 = normalize_iso2(country, rec.get("iso2") or "")
    rec["iso2"] = iso2
    region = (rec.get("region") or "Global").strip()
    blob = f"{title} {desc} {rec.get('funding', '')}"
    src_provider = rec.get("source_provider") or infer_source_provider(rec.get("id", ""), url)

    track = classify_track(title, desc, rec.get("track", ""))
    is_clinical = is_clinical_trial_record(title, desc, url, src_provider, track)
    explicit_cat = (rec.get("category_l1") or "").strip()
    if is_clinical:
        cat_l1 = "research_clinical"
        track = "clinical_trial"
    elif src_provider == "elite_wikidata_seed" and explicit_cat in CATEGORY_L1_MAP.values():
        cat_l1 = explicit_cat
    else:
        cat_l1 = classify_category_l1(track, title, desc, url=url, source_provider=src_provider)

    funding_type = classify_funding_type(blob, rec.get("funding", ""))
    trust = score_domain_trust(url, int(rec.get("source_trust") or 75))
    fee_usd = float(rec.get("fee_usd") or 0.0)
    ielts_req = rec.get("ielts_req") or "Varies"
    elig_nat = infer_eligible_nationalities(rec.get("egypt_eligible") or "Verify", iso2, region, blob)
    restricted_dom = bool(rec.get("restricted_domestic")) or is_restricted_domestic(title, desc, country, url, src_provider, elig_nat)
    egypt_ok = normalize_egypt_eligible(rec.get("egypt_eligible") or "Verify", restricted_dom, elig_nat, iso2, blob)
    if restricted_dom:
        elig_nat = "US" if iso2 == "US" else (iso2 if iso2 != "XX" else "DOMESTIC")
    elif egypt_ok == "Yes" and "EG" not in elig_nat and "ALL" not in elig_nat:
        elig_nat = f"{elig_nat}|EG" if elig_nat != "VERIFY" else "EG"

    zero_barrier = (
        (not is_clinical)
        and (not restricted_dom)
        and (fee_usd == 0.0)
        and (egypt_ok.lower() == "yes")
        and (not str(ielts_req).lower().startswith("yes"))
    )
    dl_iso, days_left, status = parse_deadline_lifecycle(rec.get("deadline", ""))

    rec["source_provider"] = src_provider
    rec["track"] = track
    rec["category_l1"] = cat_l1
    rec["restricted_domestic"] = restricted_dom
    rec["opportunity_type"] = classify_opportunity_type(cat_l1, is_clinical=is_clinical, restricted_dom=restricted_dom)
    rec["fields_of_study"] = classify_fields(blob)
    rec["education_level"] = classify_education(blob, cat_l1)
    rec["eligible_nationalities"] = elig_nat
    rec["egypt_eligible"] = egypt_ok
    rec["funding_type"] = funding_type
    rec["fee_usd"] = fee_usd
    rec["zero_barrier_flag"] = zero_barrier
    rec["delivery_mode"] = classify_delivery_mode(country, blob)
    rec["deadline_iso"] = dl_iso
    rec["days_to_deadline"] = days_left
    rec["status"] = status
    rec["funder_domain"] = extract_domain(url)
    rec["source_trust"] = trust
    prov_tier = rec.get("provenance_tier") or classify_provenance_tier(url, bool(rec.get("discovery_source")))
    rec["provenance_tier"] = prov_tier
    rec["discovery_source"] = rec.get("discovery_source") or url
    opp_score = compute_opportunity_score(
        trust,
        funding_type,
        zero_barrier,
        status,
        is_clinical=is_clinical,
        restricted_domestic=restricted_dom,
    )
    if prov_tier == "TIER_3_COMMUNITY_LEAD":
        opp_score = min(opp_score, 60)
    rec["opportunity_score"] = opp_score
    rec["simhash64"] = compute_simhash64(f"{title} {iso2} {cat_l1}")
    return rec
