import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

RAW_DIR = Path(os.getenv("RAW_DATA_DIR", "data/raw"))
RAW_DIR.mkdir(parents=True, exist_ok=True)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def normalize_text(text: str) -> str:
    if not text:
        return ""
    cleaned = re.sub(r"[^a-z0-9\s]", " ", text.lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def extract_domain(url: str) -> str:
    try:
        host = urlparse(url).netloc.lower()
        return host.removeprefix("www.")
    except Exception:
        return ""


def make_dedup_id(title: str, url: str, deadline: str = "") -> str:
    month_key = (deadline or "")[:7]
    raw = f"{normalize_text(title)}|{extract_domain(url)}|{month_key}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def infer_egypt_eligible(text: str, country_iso2: str = "") -> str:
    low = (text or "").lower()
    if "egypt" in low or "global" in low or "worldwide" in low or "all nationalities" in low:
        return "Yes"
    if "us citizens only" in low or "eu citizens only" in low or "uk residents only" in low:
        return "No"
    if country_iso2 in ("XX", "GL", "UN"):
        return "Yes"
    return "Verify"


def build_record(
    *,
    source_id: str,
    title: str,
    country: str,
    iso2: str,
    region: str,
    track: str,
    apply_with: str,
    funding: str,
    deadline: str,
    official_url: str,
    gpa_heavy: str = "No",
    ielts_req: str = "Varies",
    fee_usd: float = 0.0,
    egypt_eligible: str | None = None,
    description: str = "",
    source_trust: int = 100,
) -> dict:
    egypt_flag = egypt_eligible or infer_egypt_eligible(f"{title} {description}", iso2)
    return {
        "dedup_key": make_dedup_id(title, official_url, deadline),
        "id": source_id,
        "opportunity_name": (title or "").strip(),
        "country": (country or "Global").strip(),
        "iso2": (iso2 or "XX").upper()[:2],
        "region": (region or "Global").strip(),
        "track": (track or "other").strip(),
        "apply_with": (apply_with or "Varies").strip(),
        "funding": (funding or "Varies").strip(),
        "gpa_heavy": gpa_heavy,
        "ielts_req": ielts_req,
        "fee_usd": float(fee_usd),
        "egypt_eligible": egypt_flag,
        "deadline": (deadline or "Rolling").strip(),
        "official_url": (official_url or "").strip(),
        "source_trust": int(source_trust),
        "last_verified_utc": utc_now_iso(),
    }


def write_ndjson(filename: str, records: list[dict]) -> Path:
    out_path = RAW_DIR / filename
    with out_path.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"[OK] Wrote {len(records)} records -> {out_path}")
    return out_path
