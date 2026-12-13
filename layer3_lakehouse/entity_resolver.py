"""Layer 3 (v8): Cross-Layer Knowledge Graph Entity Resolver & Predictive Opening Calendar ($0)."""
import calendar
import csv
import json
import os
import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse
import duckdb
import requests

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
V8_DIR = Path(os.getenv("V8_LAKEHOUSE_DIR", "data/lakehouse/v8"))
SEED_CSV = Path(os.getenv("LONGTAIL_SEED_CSV", "seeds/elite_global_programs_seed.csv"))
CALENDAR_JSON = Path(os.getenv("PREDICTIVE_CALENDAR_JSON", "docs/data/predictive_calendar.json"))
REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")


def _norm_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())


def _domain(url: str) -> str:
    try:
        return urlparse(url or "").netloc.lower().removeprefix("www.")
    except Exception:
        return ""


def compute_predictive_dates(open_month: int, close_month: int, ref_date: date | None = None) -> tuple[str, str, str]:
    today = ref_date or datetime.now(timezone.utc).date()
    om = max(1, min(12, int(open_month)))
    cm = max(1, min(12, int(close_month)))

    # Choose next upcoming open_month (or current month if open_month >= today.month)
    open_year = today.year if om >= today.month else today.year + 1
    open_dt = date(open_year, om, 1)

    close_year = open_year if cm >= om else open_year + 1
    last_day = calendar.monthrange(close_year, cm)[1]
    close_dt = date(close_year, cm, last_day)
    prep_dt = open_dt - timedelta(days=30)
    return open_dt.isoformat(), close_dt.isoformat(), prep_dt.isoformat()


def _ensure_v6_parquet(dest: Path) -> Path | None:
    if dest.exists() and dest.stat().st_size > 1000:
        return dest
    url = f"https://github.com/{REPO}/releases/download/latest-planetary-v6/live_opportunities.parquet"
    try:
        r = requests.get(url, timeout=45, stream=True)
        if r.status_code == 200:
            dest.parent.mkdir(parents=True, exist_ok=True)
            with dest.open("wb") as fh:
                for chunk in r.iter_content(chunk_size=1024 * 256):
                    if chunk:
                        fh.write(chunk)
            if dest.stat().st_size > 1000:
                return dest
    except Exception:
        pass
    return None


def build_master_graph_and_calendar(
    v6_parquet: Path = LIVE_V6_PARQUET,
    v7_dir: Path = V7_DIR,
    v8_dir: Path = V8_DIR,
    calendar_out: Path = CALENDAR_JSON,
    seed_csv: Path = SEED_CSV,
    ref_date: date | None = None,
) -> dict:
    v8_dir.mkdir(parents=True, exist_ok=True)
    calendar_out.parent.mkdir(parents=True, exist_ok=True)

    orgs_pq = v7_dir / "organizations.parquet"
    ents_pq = v7_dir / "program_entities.parquet"
    cycs_pq = v7_dir / "program_cycles.parquet"
    rules_pq = v7_dir / "eligibility_rules.parquet"
    for req_pq in (orgs_pq, ents_pq, cycs_pq, rules_pq):
        if not req_pq.exists():
            raise FileNotFoundError(f"Missing v7 Parquet table: {req_pq}")

    con = duckdb.connect()
    orgs = con.execute(
        f"SELECT org_id, canonical_name, domain, official_url, trust_score FROM read_parquet('{orgs_pq.as_posix()}')"
    ).fetchall()
    ents = con.execute(
        f"""
        SELECT entity_id, slug, org_id, canonical_name, category_l1,
               recurrence_pattern, typical_open_month, typical_close_month
        FROM read_parquet('{ents_pq.as_posix()}')
        """
    ).fetchall()
    cycs = con.execute(
        f"SELECT cycle_id, entity_id, cycle_label, official_apply_url FROM read_parquet('{cycs_pq.as_posix()}')"
    ).fetchall()
    rules = con.execute(
        f"""
        SELECT rule_id, cycle_id, english_test_policy, required_documents, eligible_iso2_allow, extraction_confidence
        FROM read_parquet('{rules_pq.as_posix()}')
        """
    ).fetchall()

    edges: list[dict] = []
    org_by_domain: dict[str, str] = {}
    org_by_norm: dict[str, str] = {}
    org_url_by_id: dict[str, str] = {}

    for oid, cname, dom, url, trust in orgs:
        org_url_by_id[oid] = url or ""
        if dom:
            org_by_domain[dom.lower()] = oid
        if cname:
            org_by_norm[_norm_name(cname)] = oid

    ent_by_org: dict[str, list[tuple[str, str]]] = defaultdict(list)
    cyc_url_by_id: dict[str, str] = {}
    for cid, eid, clabel, aurl in cycs:
        cyc_url_by_id[cid] = aurl or ""
        edges.append({
            "source_node": eid,
            "edge_type": "HAS_CYCLE",
            "target_node": cid,
            "weight": 1.0,
            "provenance_url": aurl or "",
        })

    for eid, slug, oid, cname, cat_l1, recur, om, cm in ents:
        ent_by_org[oid].append((eid, cname))
        edges.append({
            "source_node": oid,
            "edge_type": "FUNDS",
            "target_node": eid,
            "weight": 1.0,
            "provenance_url": org_url_by_id.get(oid, ""),
        })

    for rid, cid, eng_pol, req_docs, iso_allow, conf in rules:
        if rid == "rule_placeholder":
            continue
        prov = cyc_url_by_id.get(cid, "")
        w = float(conf or 0.7)
        if eng_pol and eng_pol != "varies":
            edges.append({
                "source_node": cid,
                "edge_type": "REQUIRES",
                "target_node": f"english:{eng_pol}",
                "weight": w,
                "provenance_url": prov,
            })
        for doc in (req_docs or []):
            edges.append({
                "source_node": cid,
                "edge_type": "REQUIRES",
                "target_node": f"doc:{doc}",
                "weight": w,
                "provenance_url": prov,
            })

    # Fuse with v6 Massive Lakehouse by funder_domain + normalized name
    resolved_v6_matches = 0
    v6_path = _ensure_v6_parquet(v6_parquet)
    if v6_path and v6_path.exists():
        v6_rows = con.execute(
            f"""
            SELECT id, opportunity_name, funder_domain, official_url, source_trust
            FROM read_parquet('{v6_path.as_posix()}')
            WHERE funder_domain IS NOT NULL AND funder_domain <> ''
            LIMIT 25000
            """
        ).fetchall()
        for opp_id, opp_name, fdom, ourl, trust in v6_rows:
            dom = (fdom or _domain(ourl or "")).lower().removeprefix("www.")
            matched_oid = org_by_domain.get(dom)
            if not matched_oid and opp_name:
                matched_oid = org_by_norm.get(_norm_name(opp_name))
            if matched_oid:
                resolved_v6_matches += 1
                edges.append({
                    "source_node": matched_oid,
                    "edge_type": "FUNDS",
                    "target_node": f"v6:{opp_id}",
                    "weight": round(float(trust or 80) / 100.0, 2),
                    "provenance_url": ourl or "",
                })
                for eid, _ in ent_by_org.get(matched_oid, [])[:1]:
                    edges.append({
                        "source_node": f"v6:{opp_id}",
                        "edge_type": "MENTIONED_IN",
                        "target_node": eid,
                        "weight": 0.9,
                        "provenance_url": ourl or "",
                    })

    tmp_ndjson = v8_dir / "_tmp_edges.ndjson"
    with tmp_ndjson.open("w", encoding="utf-8") as fh:
        for e in edges:
            fh.write(json.dumps(e, ensure_ascii=False) + "\n")

    edges_pq = v8_dir / "master_graph_edges.parquet"
    con.execute(
        f"""
        COPY (
            SELECT * FROM read_json_auto('{tmp_ndjson.as_posix()}', ignore_errors=true)
        ) TO '{edges_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )
    tmp_ndjson.unlink(missing_ok=True)

    # Predictive Opening Calendar for annual/biannual recurring programs
    today = ref_date or datetime.now(timezone.utc).date()
    by_month: dict[str, list[dict]] = defaultdict(list)
    upcoming_90d: list[dict] = []
    seed_urls: dict[str, str] = {}
    if seed_csv.exists():
        with seed_csv.open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                seed_urls[row["slug"]] = row["official_url"]

    recurring_items = 0
    for eid, slug, oid, cname, cat_l1, recur, om, cm in ents:
        if recur not in ("annual", "biannual", "triannual"):
            continue
        if om is None or cm is None:
            continue
        recurring_items += 1
        open_dt_s, close_dt_s, prep_dt_s = compute_predictive_dates(om, cm, ref_date=today)
        entry = {
            "entity_id": eid,
            "slug": slug,
            "canonical_name": cname,
            "category_l1": cat_l1,
            "recurrence_pattern": recur,
            "predicted_next_open_date": open_dt_s,
            "predicted_deadline_date": close_dt_s,
            "prep_start_date": prep_dt_s,
            "official_url": seed_urls.get(slug, ""),
        }
        month_key = open_dt_s[:7]
        by_month[month_key].append(entry)
        days_until_open = (date.fromisoformat(open_dt_s) - today).days
        if 0 <= days_until_open <= 90:
            upcoming_90d.append(entry)

    calendar_doc = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "reference_date": today.isoformat(),
        "total_recurring_programs": recurring_items,
        "opening_within_90_days_count": len(upcoming_90d),
        "upcoming_next_90_days": sorted(upcoming_90d, key=lambda x: x["predicted_next_open_date"]),
        "by_month": {k: by_month[k] for k in sorted(by_month.keys())},
    }
    calendar_out.write_text(json.dumps(calendar_doc, ensure_ascii=False, indent=2), encoding="utf-8")

    summary = {
        "total_graph_edges": len(edges),
        "resolved_v6_matches": resolved_v6_matches,
        "recurring_calendar_programs": recurring_items,
        "opening_within_90_days": len(upcoming_90d),
        "edges_parquet": str(edges_pq),
        "calendar_json": str(calendar_out),
    }
    print(f"[entity-resolver-v8] Built {len(edges):,} graph edges (v6_resolved={resolved_v6_matches:,}) & predictive calendar ({recurring_items} recurring programs).")
    return summary


if __name__ == "__main__":
    build_master_graph_and_calendar()
