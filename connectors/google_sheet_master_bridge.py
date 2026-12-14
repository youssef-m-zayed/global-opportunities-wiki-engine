"""Phase 1 (v13): Zero-Touch Google Sheet Master Bridge + Curated Drive Deep Sync Fallback ($0)."""
import csv
import io
import json
import os
from pathlib import Path
import requests
from connectors.common import build_record, write_ndjson
from layer4_quality_engine.classifier_and_scorer import enrich_record

SHEET_ID = os.getenv("MASTER_SHEET_ID", "1JnxP7E4Z157-ZK3kHXYamDpKrTqjKsnu99LnruMnF8E").strip()
SHEET_NAME = os.getenv("MASTER_SHEET_TAB", "Wikipedia Catalog (Auto)").strip()
DEFAULT_CSV_URL = (
    f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/gviz/tq?tqx=out:csv&sheet={requests.utils.quote(SHEET_NAME)}"
    if SHEET_ID else ""
)
MASTER_SHEET_CSV_URL = os.getenv("MASTER_SHEET_CSV_URL", DEFAULT_CSV_URL).strip()
DRIVE_SEEDS_JSON = Path(os.getenv("DRIVE_DEEP_SYNC_JSON", "data/drive_deep_sync_seeds.json"))


def load_drive_deep_sync_records() -> list[dict]:
    if not DRIVE_SEEDS_JSON.exists():
        return []
    raw_items = json.loads(DRIVE_SEEDS_JSON.read_text(encoding="utf-8"))
    out: list[dict] = []
    for item in raw_items:
        iso2 = (item.get("iso2") or "XX").upper()[:2]
        if iso2 == "GL":
            iso2 = "XX"
        rec = build_record(
            source_id=item["id"],
            title=item["opportunity_name"],
            country=item.get("country") or "Global",
            iso2=iso2,
            region="Global" if iso2 == "XX" else ("MENA" if iso2 == "EG" else "Global"),
            track=item.get("track") or "fellowship",
            apply_with="Official Portal (Drive Deep Sync)",
            funding=item.get("funding") or "Fully Funded",
            deadline=item.get("deadline") or "Annual",
            official_url=item["official_url"],
            ielts_req="Varies",
            fee_usd=0.0,
            egypt_eligible="Yes" if item.get("egypt_eligible", True) else "Verify",
            description=f"{item['opportunity_name']} ({item.get('funding', '')})",
            source_trust=99,
        )
        rec["source_provider"] = item.get("source") or "drive_deep_sync"
        rec["provenance_tier"] = item.get("provenance_tier") or "TIER_1_OFFICIAL"
        rec["discovery_source"] = item["official_url"]
        rec = enrich_record(rec)
        if item.get("category_l1"):
            rec["category_l1"] = item["category_l1"]
        rec["egypt_eligible"] = "Yes"
        out.append(rec)
    return out


def fetch_sheet_csv_rows(csv_url: str = MASTER_SHEET_CSV_URL) -> list[dict]:
    if not csv_url:
        return []
    try:
        r = requests.get(
            csv_url,
            headers={"User-Agent": "GlobalOpportunitiesWikiBot/13.0"},
            timeout=15,
            allow_redirects=False,
        )
        # Private Google Sheets return 302 login redirect or 401/403 — fall back cleanly
        if r.status_code != 200 or "<html" in r.text[:250].lower():
            return []
        reader = csv.DictReader(io.StringIO(r.text))
        rows: list[dict] = []
        for idx, row in enumerate(reader, start=1):
            title = (row.get("opportunity_name") or row.get("Name") or row.get("Program") or "").strip()
            url = (row.get("official_url") or row.get("URL") or row.get("Link") or "").strip()
            if not title or not url.startswith("http"):
                continue
            iso2 = (row.get("iso2") or row.get("Country ISO2") or "XX").strip().upper()[:2]
            rec = build_record(
                source_id=row.get("id") or f"GSHEET-{idx:04d}",
                title=title,
                country=(row.get("country") or row.get("Country") or "Global").strip(),
                iso2=iso2,
                region="Global",
                track=(row.get("track") or "degree_scholarship").strip(),
                apply_with="Google Sheet Master Catalog",
                funding=(row.get("funding") or row.get("Funding") or "Check Portal").strip(),
                deadline=(row.get("deadline") or row.get("Deadline") or "Check Portal").strip(),
                official_url=url,
                ielts_req=(row.get("ielts_req") or "Varies").strip(),
                fee_usd=float(row.get("fee_usd") or 0.0),
                egypt_eligible=(row.get("egypt_eligible") or "Yes").strip(),
                source_trust=98,
            )
            rec["source_provider"] = "google_sheet_master"
            rec["provenance_tier"] = "TIER_1_OFFICIAL"
            rec["discovery_source"] = csv_url
            rows.append(enrich_record(rec))
        return rows
    except Exception:
        return []


def run() -> list[dict]:
    sheet_recs = fetch_sheet_csv_rows()
    drive_recs = load_drive_deep_sync_records()

    # Merge sheet + curated drive_deep_sync deduplicated by official_url / dedup_key
    by_url: dict[str, dict] = {}
    for rec in drive_recs + sheet_recs:
        u = (rec.get("official_url") or "").strip().lower().rstrip("/")
        if u and u not in by_url:
            by_url[u] = rec

    merged = list(by_url.values())
    write_ndjson("google_sheet_master_bridge.ndjson", merged)
    print(f"[sheet-bridge-v13] drive_seeds={len(drive_recs)}, sheet_live={len(sheet_recs)}, emitted={len(merged)}")
    return merged


if __name__ == "__main__":
    run()
