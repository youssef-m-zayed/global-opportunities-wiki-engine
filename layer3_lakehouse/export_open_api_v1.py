"""Moat 6 (v13): Versioned Public Open API v1 Shards + RSS Feed Exporter ($0 Static CDN)."""
import json
import os
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
import duckdb

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
TRUST_V13_PARQUET = Path(os.getenv("TRUST_V13_PARQUET", "data/lakehouse/v13/trust_scores.parquet"))
STATS_JSON = Path(os.getenv("DOCS_STATS_JSON", "docs/data/stats.json"))
HEALTH_JSON = Path(os.getenv("DOCS_HEALTH_JSON", "docs/data/health.json"))
AUTO_SOURCES_JSON = Path(os.getenv("AUTO_DISCOVERED_SOURCES_JSON", "seeds/auto_discovered_sources.json"))
API_V1_DIR = Path(os.getenv("API_V1_DIR", "docs/api/v1"))


def export_open_api_v1(
    live_pq: Path = LIVE_V6_PARQUET,
    trust_pq: Path = TRUST_V13_PARQUET,
    api_dir: Path = API_V1_DIR,
) -> dict:
    api_dir.mkdir(parents=True, exist_ok=True)
    countries_dir = api_dir / "countries"
    cats_dir = api_dir / "categories"
    rss_dir = api_dir / "rss"
    for d in (countries_dir, cats_dir, rss_dir):
        d.mkdir(parents=True, exist_ok=True)

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stats = json.loads(STATS_JSON.read_text(encoding="utf-8")) if STATS_JSON.exists() else {}
    health = json.loads(HEALTH_JSON.read_text(encoding="utf-8")) if HEALTH_JSON.exists() else {}
    auto_src = json.loads(AUTO_SOURCES_JSON.read_text(encoding="utf-8")) if AUTO_SOURCES_JSON.exists() else {}

    rev_file = api_dir / "revisions_latest.json"
    rev_data = json.loads(rev_file.read_text(encoding="utf-8")) if rev_file.exists() else {}

    v1_stats = {
        **stats,
        "api_version": "v1",
        "generated_at_utc": now_iso,
        "provider_diversity": int(stats.get("provider_diversity") or 0),
        "auto_discovered_sources_count": int(auto_src.get("total_auto_discovered") or 0),
        "immutable_revisions_count": int(rev_data.get("total_immutable_revisions") or 0),
        "connectors_healthy": int(health.get("healthy_count") or 0),
        "connectors_quarantined": int(health.get("degraded_quarantined_count") or 0),
    }
    (api_dir / "stats.json").write_text(json.dumps(v1_stats, indent=2), encoding="utf-8")
    if STATS_JSON.exists():
        merged_docs_stats = {
            **stats,
            "generated_at_utc": now_iso,
            "provider_diversity": v1_stats["provider_diversity"],
            "auto_discovered_sources_count": v1_stats["auto_discovered_sources_count"],
            "immutable_revisions_count": v1_stats["immutable_revisions_count"],
        }
        STATS_JSON.write_text(json.dumps(merged_docs_stats, indent=2), encoding="utf-8")
    if HEALTH_JSON.exists():
        (api_dir / "health.json").write_text(HEALTH_JSON.read_text(encoding="utf-8"), encoding="utf-8")

    countries_written = 0
    categories_written = 0
    rss_items = 0

    if live_pq.exists():
        con = duckdb.connect()
        cols_present = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{live_pq.as_posix()}')").fetchall()}
        prov_tier_expr = "COALESCE(l.provenance_tier, 'TIER_2_VERIFIED_AGGREGATOR')" if "provenance_tier" in cols_present else "'TIER_2_VERIFIED_AGGREGATOR'"

        if trust_pq.exists():
            con.execute(
                f"""
                CREATE TEMP TABLE api_src AS
                SELECT l.dedup_key, l.opportunity_name, l.category_l1, l.track, l.country, l.iso2,
                       l.funding_type, l.funding, l.fee_usd, l.egypt_eligible, l.ielts_req,
                       l.zero_barrier_flag, l.deadline, l.deadline_iso, l.status, l.official_url,
                       l.source_provider, l.source_trust, l.opportunity_score,
                       {prov_tier_expr} AS provenance_tier,
                       COALESCE(t.trust_rank, l.source_trust) AS trust_rank,
                       COALESCE(t.scam_risk_flags, []::VARCHAR[]) AS scam_risk_flags
                FROM read_parquet('{live_pq.as_posix()}') l
                LEFT JOIN read_parquet('{trust_pq.as_posix()}') t ON l.dedup_key = t.dedup_key
                WHERE l.status <> 'expired' AND l.category_l1 <> 'funder_graph'
                """
            )
        else:
            con.execute(
                f"""
                CREATE TEMP TABLE api_src AS
                SELECT l.dedup_key, l.opportunity_name, l.category_l1, l.track, l.country, l.iso2,
                       l.funding_type, l.funding, l.fee_usd, l.egypt_eligible, l.ielts_req,
                       l.zero_barrier_flag, l.deadline, l.deadline_iso, l.status, l.official_url,
                       l.source_provider, l.source_trust, l.opportunity_score,
                       {prov_tier_expr} AS provenance_tier,
                       l.source_trust AS trust_rank,
                       []::VARCHAR[] AS scam_risk_flags
                FROM read_parquet('{live_pq.as_posix()}') l
                WHERE l.status <> 'expired' AND l.category_l1 <> 'funder_graph'
                """
            )

        out_cols = [
            "dedup_key", "opportunity_name", "category_l1", "track", "country", "iso2",
            "funding_type", "funding", "fee_usd", "egypt_eligible", "ielts_req",
            "zero_barrier_flag", "deadline", "deadline_iso", "status", "official_url",
            "source_provider", "opportunity_score", "provenance_tier", "trust_rank", "scam_risk_flags",
        ]

        # Top 100 per country ISO2
        isos = [r[0] for r in con.execute("SELECT DISTINCT iso2 FROM api_src WHERE iso2 IS NOT NULL AND iso2 <> ''").fetchall()]
        for iso in isos:
            safe_iso = "".join(c for c in str(iso).upper() if c.isalnum())
            if not safe_iso:
                continue
            rows = con.execute(
                f"SELECT {', '.join(out_cols)} FROM api_src WHERE iso2 = ? ORDER BY opportunity_score DESC, trust_rank DESC LIMIT 100",
                [iso],
            ).fetchall()
            (countries_dir / f"{safe_iso}.json").write_text(
                json.dumps([dict(zip(out_cols, r)) for r in rows], ensure_ascii=False, default=str),
                encoding="utf-8",
            )
            countries_written += 1

        # Top 100 per category_l1
        cats = [r[0] for r in con.execute("SELECT DISTINCT category_l1 FROM api_src WHERE category_l1 IS NOT NULL").fetchall()]
        for cat in cats:
            safe_cat = "".join(c for c in str(cat).lower() if c.isalnum() or c == "_")
            if not safe_cat:
                continue
            rows = con.execute(
                f"SELECT {', '.join(out_cols)} FROM api_src WHERE category_l1 = ? ORDER BY opportunity_score DESC, trust_rank DESC LIMIT 100",
                [cat],
            ).fetchall()
            (cats_dir / f"{safe_cat}.json").write_text(
                json.dumps([dict(zip(out_cols, r)) for r in rows], ensure_ascii=False, default=str),
                encoding="utf-8",
            )
            categories_written += 1

        # RSS 2.0 XML feed for top 50 Egypt zero-barrier opportunities
        eg_rows = con.execute(
            """
            SELECT opportunity_name, official_url, funding, category_l1, deadline, country
            FROM api_src
            WHERE zero_barrier_flag = TRUE AND LOWER(egypt_eligible) = 'yes'
            ORDER BY opportunity_score DESC, trust_rank DESC
            LIMIT 50
            """
        ).fetchall()
        rss_root = ET.Element("rss", version="2.0")
        ch = ET.SubElement(rss_root, "channel")
        ET.SubElement(ch, "title").text = "Global Opportunities Wikipedia — Egypt Zero-Barrier Top 50"
        ET.SubElement(ch, "link").text = "https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/"
        ET.SubElement(ch, "description").text = "Verified $0-fee, Egypt-eligible, no-mandatory-IELTS global opportunities."
        ET.SubElement(ch, "lastBuildDate").text = now_iso
        for name, url, funding, cat, dl, cntry in eg_rows:
            it = ET.SubElement(ch, "item")
            ET.SubElement(it, "title").text = str(name or "")
            ET.SubElement(it, "link").text = str(url or "")
            ET.SubElement(it, "description").text = f"[{cat}] {cntry} | Funding: {funding} | Deadline: {dl}"
            ET.SubElement(it, "guid").text = str(url or name or "")
            rss_items += 1
        ET.ElementTree(rss_root).write(rss_dir / "egypt_zero_barrier.xml", encoding="utf-8", xml_declaration=True)

    print(f"[open-api-v1] countries={countries_written}, categories={categories_written}, rss_items={rss_items} -> {api_dir}")
    return {"countries_written": countries_written, "categories_written": categories_written, "rss_items": rss_items}


if __name__ == "__main__":
    export_open_api_v1()
