"""Layer 3 (v7): Multi-Table Wikidata Lakehouse Exporter (4 Parquet Tables + JSON-LD)."""
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
import duckdb

SEED_CSV = Path(os.getenv("LONGTAIL_SEED_CSV", "seeds/elite_global_programs_seed.csv"))
ELITE_NDJSON = Path(os.getenv("ELITE_RAW_NDJSON", "data/raw/layer2_longtail_elite.ndjson"))
STATE_JSON = Path(os.getenv("LONGTAIL_STATE_JSON", "data/out/longtail_monitor_state.json"))
RULES_NDJSON = Path(os.getenv("V7_RULES_NDJSON", "data/out/v7_eligibility_rules.ndjson"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
DOCS_DATA_DIR = Path(os.getenv("DOCS_DATA_DIR", "docs/data"))
REPO = os.getenv("GITHUB_REPOSITORY", "youssef-m-zayed/global-opportunities-wiki-engine")
RELEASE_TAG = os.getenv("V7_RELEASE_TAG", "latest-planetary-v7")


def _domain(url: str) -> str:
    try:
        return urlparse(url or "").netloc.lower().removeprefix("www.")
    except Exception:
        return ""


def _org_id(org_name: str, domain: str) -> str:
    key = domain or org_name.strip().lower()
    return f"org_{hashlib.sha256(key.encode('utf-8')).hexdigest()[:16]}"


def export_v7_lakehouse() -> dict:
    V7_DIR.mkdir(parents=True, exist_ok=True)
    DOCS_DATA_DIR.mkdir(parents=True, exist_ok=True)

    if not SEED_CSV.exists():
        raise FileNotFoundError(f"Seed CSV not found: {SEED_CSV}")

    con = duckdb.connect()
    con.execute(
        f"""
        CREATE TABLE seeds AS
        SELECT * FROM read_csv_auto('{SEED_CSV.as_posix()}', header=true)
        """
    )

    state_map = json.loads(STATE_JSON.read_text(encoding="utf-8")) if STATE_JSON.exists() else {}

    elite_map: dict[str, dict] = {}
    if ELITE_NDJSON.exists() and ELITE_NDJSON.stat().st_size > 0:
        for line in ELITE_NDJSON.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
                elite_map[rec.get("official_url", "").strip()] = rec
            except Exception:
                continue

    seed_rows = con.execute(
        """
        SELECT slug, canonical_name, org_name, org_type, country_iso2, category_l1,
               recurrence_pattern, typical_open_month, typical_close_month, official_url
        FROM seeds
        """
    ).fetchall()

    orgs_by_id: dict[str, dict] = {}
    entities: list[dict] = []
    cycles: list[dict] = []
    cycle_by_slug: dict[str, str] = {}

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cycle_label = "2026-2027"

    for (slug, cname, org_name, org_type, iso2, cat_l1, recur, open_mo, close_mo, url) in seed_rows:
        dom = _domain(url)
        oid = _org_id(org_name, dom)
        if oid not in orgs_by_id:
            orgs_by_id[oid] = {
                "org_id": oid,
                "canonical_name": org_name,
                "org_type": org_type or "foundation",
                "domain": dom or None,
                "country_iso2": (iso2 or "XX").upper()[:2],
                "official_url": f"https://{dom}/" if dom else url,
                "trust_score": 98,
            }

        eid = f"ent_{hashlib.sha256(slug.encode('utf-8')).hexdigest()[:16]}"
        entities.append({
            "entity_id": eid,
            "slug": slug,
            "org_id": oid,
            "canonical_name": cname,
            "category_l1": cat_l1,
            "recurrence_pattern": recur or "annual",
            "typical_open_month": int(open_mo) if open_mo is not None else None,
            "typical_close_month": int(close_mo) if close_mo is not None else None,
            "verified_tier": 1,
            "scam_risk_score": 0,
        })

        st = state_map.get(url.strip(), {})
        el = elite_map.get(url.strip(), {})
        cid = f"cyc_{hashlib.sha256(f'{slug}|{cycle_label}'.encode('utf-8')).hexdigest()[:16]}"
        cycle_by_slug[slug] = cid
        open_sig = st.get("open_signal") or el.get("status") or "check_page"
        status_norm = "open" if open_sig == "open" else ("closed" if open_sig == "closed" else "rolling")
        cycles.append({
            "cycle_id": cid,
            "entity_id": eid,
            "cycle_label": cycle_label,
            "status": status_norm,
            "official_apply_url": url.strip(),
            "last_http_status": int(st.get("last_http_status") or 0) or None,
            "last_checked_at": st.get("last_checked_at") or now_iso,
            "content_sha256": st.get("last_content_sha256") or None,
        })

    rules_list: list[dict] = []
    if RULES_NDJSON.exists() and RULES_NDJSON.stat().st_size > 0:
        for line in RULES_NDJSON.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                r = json.loads(line)
                slug = r.get("slug", "")
                r["cycle_id"] = cycle_by_slug.get(slug, f"cyc_{slug}")
                r["evidence_quotes"] = json.dumps(r.get("evidence_quotes") or [], ensure_ascii=False)
                rules_list.append(r)
            except Exception:
                continue

    if not rules_list:
        rules_list.append({
            "rule_id": "rule_placeholder",
            "cycle_id": cycles[0]["cycle_id"] if cycles else "cyc_none",
            "slug": entities[0]["slug"] if entities else "none",
            "eligible_iso2_allow": ["ALL"],
            "eligible_iso2_deny": [],
            "min_age": None,
            "max_age": None,
            "allowed_current_degrees": ["open_any"],
            "target_degrees": ["open_any"],
            "min_gpa_percent": None,
            "english_test_policy": "varies",
            "min_ielts_score": None,
            "tuition_pct": None,
            "monthly_stipend_usd": None,
            "flights_covered": False,
            "housing_covered": False,
            "visa_covered": False,
            "health_insurance_covered": False,
            "required_documents": [],
            "evidence_quotes": "[]",
            "extraction_method": "rule_parser",
            "extraction_confidence": 0.35,
            "extracted_at_utc": now_iso,
        })

    tmp_dir = V7_DIR / "_tmp_json"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    files_map = {
        "organizations": list(orgs_by_id.values()),
        "program_entities": entities,
        "program_cycles": cycles,
        "eligibility_rules": rules_list,
    }

    for tbl_name, rows in files_map.items():
        ndj = tmp_dir / f"{tbl_name}.ndjson"
        with ndj.open("w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        pq_out = V7_DIR / f"{tbl_name}.parquet"
        con.execute(
            f"""
            COPY (
                SELECT * FROM read_json_auto('{ndj.as_posix()}', ignore_errors=true, union_by_name=true)
            ) TO '{pq_out.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        ndj.unlink(missing_ok=True)
    tmp_dir.rmdir()

    rules_by_slug = {r.get("slug"): r for r in rules_list if r.get("rule_id") != "rule_placeholder"}
    jsonld_graph = []
    for ent in entities:
        org = orgs_by_id.get(ent["org_id"], {})
        rule = rules_by_slug.get(ent["slug"], {})
        jsonld_graph.append({
            "@type": "EducationalOccupationalProgram",
            "@id": f"https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/v7/entity/{ent['slug']}",
            "identifier": ent["entity_id"],
            "name": ent["canonical_name"],
            "provider": {
                "@type": "Organization",
                "name": org.get("canonical_name"),
                "url": org.get("official_url"),
                "addressCountry": org.get("country_iso2"),
            },
            "programType": ent["category_l1"],
            "url": next((c["official_apply_url"] for c in cycles if c["entity_id"] == ent["entity_id"]), ""),
            "financialAid": {
                "tuitionPct": rule.get("tuition_pct"),
                "monthlyStipendUsd": rule.get("monthly_stipend_usd"),
                "flightsCovered": rule.get("flights_covered"),
                "housingCovered": rule.get("housing_covered"),
            },
            "eligibility": {
                "eligibleIso2Allow": rule.get("eligible_iso2_allow", ["ALL"]),
                "englishTestPolicy": rule.get("english_test_policy", "varies"),
                "minGpaPercent": rule.get("min_gpa_percent"),
                "maxAge": rule.get("max_age"),
            },
        })

    jsonld_doc = {
        "@context": "https://schema.org",
        "generatedAt": now_iso,
        "@graph": jsonld_graph,
    }
    (DOCS_DATA_DIR / "entities_jsonld.json").write_text(json.dumps(jsonld_doc, ensure_ascii=False, indent=2), encoding="utf-8")

    real_rules = [r for r in rules_list if r.get("rule_id") != "rule_placeholder"]
    v7_stats = {
        "engine_version": "v7.0-wikidata-sovereign-graph",
        "updated_at_utc": now_iso,
        "organizations_count": len(orgs_by_id),
        "program_entities_count": len(entities),
        "program_cycles_count": len(cycles),
        "eligibility_rules_count": len(real_rules),
        "fully_funded_count": sum(1 for r in real_rules if r.get("tuition_pct") == 100),
        "no_ielts_or_moi_count": sum(1 for r in real_rules if r.get("english_test_policy") in ("not_required", "moi_accepted", "waived_at_application")),
        "parquet_urls": {
            "organizations": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/organizations.parquet",
            "program_entities": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/program_entities.parquet",
            "program_cycles": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/program_cycles.parquet",
            "eligibility_rules": f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/eligibility_rules.parquet",
        },
        "jsonld_url": f"https://{REPO.split('/')[0]}.github.io/{REPO.split('/')[1]}/data/entities_jsonld.json",
    }
    (DOCS_DATA_DIR / "v7_stats.json").write_text(json.dumps(v7_stats, indent=2), encoding="utf-8")
    print(f"[wikidata-v7] Exported 4 Parquet tables ({len(orgs_by_id)} orgs, {len(entities)} entities, {len(cycles)} cycles, {len(real_rules)} rules) -> {V7_DIR}")
    return v7_stats


if __name__ == "__main__":
    export_v7_lakehouse()
