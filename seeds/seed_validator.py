"""Validator for seeds/elite_global_programs_seed.csv (v8 500+ Long-Tail Radar)."""
import csv
import sys
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse
from schema.canonical_schema import CATEGORY_L1_ENUM

SEED_CSV = Path("seeds/elite_global_programs_seed.csv")
MIN_PROGRAMS = 500


def validate_seeds(csv_path: Path = SEED_CSV, min_count: int = MIN_PROGRAMS) -> dict:
    if not csv_path.exists():
        raise FileNotFoundError(f"Seed CSV missing: {csv_path}")

    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))

    errors: list[str] = []
    seen_slugs: set[str] = set()
    seen_urls: set[str] = set()
    cat_counts: Counter[str] = Counter()
    iso_counts: Counter[str] = Counter()

    for idx, row in enumerate(rows, start=2):
        slug = (row.get("slug") or "").strip()
        cname = (row.get("canonical_name") or "").strip()
        org_name = (row.get("org_name") or "").strip()
        iso2 = (row.get("country_iso2") or "").strip().upper()
        cat = (row.get("category_l1") or "").strip()
        url = (row.get("official_url") or "").strip()
        open_m = (row.get("typical_open_month") or "").strip()
        close_m = (row.get("typical_close_month") or "").strip()

        if not slug or " " in slug:
            errors.append(f"Row {idx}: invalid slug '{slug}'")
        elif slug in seen_slugs:
            errors.append(f"Row {idx}: duplicate slug '{slug}'")
        seen_slugs.add(slug)

        if not cname or not org_name:
            errors.append(f"Row {idx}: missing canonical_name or org_name")

        if cat not in CATEGORY_L1_ENUM:
            errors.append(f"Row {idx}: invalid category_l1 '{cat}'")
        cat_counts[cat] += 1

        if len(iso2) != 2 or not iso2.isalpha():
            errors.append(f"Row {idx}: invalid country_iso2 '{iso2}'")
        iso_counts[iso2] += 1

        parsed = urlparse(url)
        domain = parsed.netloc.lower().removeprefix("www.")
        if parsed.scheme != "https" or not domain or "." not in domain:
            errors.append(f"Row {idx}: invalid https official_url '{url}'")
        elif url in seen_urls:
            errors.append(f"Row {idx}: duplicate official_url '{url}'")
        seen_urls.add(url)

        for label, m_val in (("open", open_m), ("close", close_m)):
            if not m_val.isdigit() or not (1 <= int(m_val) <= 12):
                errors.append(f"Row {idx}: invalid {label} month '{m_val}'")

    if len(rows) < min_count:
        errors.append(f"Expected >= {min_count} programs, found {len(rows)}")
    if len(cat_counts) < 6:
        errors.append(f"Category distribution too narrow: {dict(cat_counts)}")
    if len(iso_counts) < 35:
        errors.append(f"Country distribution too narrow ({len(iso_counts)} countries)")

    if errors:
        raise ValueError("Seed validation failed:\n" + "\n".join(errors[:25]))

    return {
        "total_programs": len(rows),
        "unique_slugs": len(seen_slugs),
        "unique_urls": len(seen_urls),
        "countries_represented": len(iso_counts),
        "by_category_l1": dict(cat_counts),
    }


if __name__ == "__main__":
    try:
        summary = validate_seeds()
        print(f"SEED_VALIDATOR=PASS {summary}")
    except Exception as exc:
        print(f"SEED_VALIDATOR=FAIL\n{exc}", file=sys.stderr)
        raise SystemExit(1)
