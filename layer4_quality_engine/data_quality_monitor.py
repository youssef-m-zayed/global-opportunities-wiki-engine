"""Layer 4 (v8): Data Observability, Integrity & Quality Gate Monitor ($0)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import duckdb

LIVE_V6_PARQUET = Path(os.getenv("LIVE_PARQUET_PATH", "data/lakehouse/live_opportunities.parquet"))
V7_DIR = Path(os.getenv("V7_LAKEHOUSE_DIR", "data/lakehouse/v7"))
V8_DIR = Path(os.getenv("V8_LAKEHOUSE_DIR", "data/lakehouse/v8"))
DQ_REPORT_JSON = Path(os.getenv("DQ_REPORT_JSON", "docs/data/dq_report.json"))


def evaluate_data_quality(
    v6_parquet: Path = LIVE_V6_PARQUET,
    v7_dir: Path = V7_DIR,
    v8_dir: Path = V8_DIR,
    out_path: Path = DQ_REPORT_JSON,
) -> dict:
    con = duckdb.connect()

    total_entities = 0
    entity_dups = 0
    avg_conf = 0.0
    completeness_pct = 0.0

    ents_pq = v7_dir / "program_entities.parquet"
    rules_pq = v7_dir / "eligibility_rules.parquet"
    edges_pq = v8_dir / "master_graph_edges.parquet"

    if ents_pq.exists():
        row = con.execute(
            f"SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT entity_id) FROM read_parquet('{ents_pq.as_posix()}')"
        ).fetchone()
        total_entities = int(row[0] or 0)
        entity_dups = int(row[1] or 0)

    if rules_pq.exists():
        r_row = con.execute(
            f"""
            SELECT
                AVG(COALESCE(extraction_confidence, 0.0)),
                AVG(
                    (CASE WHEN english_test_policy <> 'varies' THEN 1.0 ELSE 0.0 END +
                     CASE WHEN tuition_pct IS NOT NULL THEN 1.0 ELSE 0.0 END +
                     CASE WHEN len(required_documents) > 0 THEN 1.0 ELSE 0.0 END +
                     CASE WHEN len(evidence_quotes) > 2 THEN 1.0 ELSE 0.0 END) / 4.0
                ) * 100.0
            FROM read_parquet('{rules_pq.as_posix()}')
            WHERE rule_id <> 'rule_placeholder'
            """
        ).fetchone()
        avg_conf = round(float(r_row[0] or 0.0), 3)
        completeness_pct = round(float(r_row[1] or 0.0), 2)

    total_live_opps = 0
    opp_dups = 0
    expired_leaks = 0
    countries_covered = 0
    provider_diversity = 0
    if v6_parquet.exists():
        v6_row = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(*) - COUNT(DISTINCT dedup_key),
                SUM(CASE WHEN source_provider = 'grants_gov' AND status = 'expired' THEN 1 ELSE 0 END),
                COUNT(DISTINCT NULLIF(iso2, 'XX')),
                COUNT(DISTINCT source_provider)
            FROM read_parquet('{v6_parquet.as_posix()}')
            """
        ).fetchone()
        total_live_opps = int(v6_row[0] or 0)
        opp_dups = int(v6_row[1] or 0)
        expired_leaks = int(v6_row[2] or 0)
        countries_covered = int(v6_row[3] or 0)
        provider_diversity = int(v6_row[4] or 0)

    graph_edges_count = 0
    if edges_pq.exists():
        graph_edges_count = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{edges_pq.as_posix()}')").fetchone()[0] or 0)

    duplicate_key_count = entity_dups + opp_dups
    healthy = (expired_leaks == 0) and (duplicate_key_count == 0) and (total_entities > 0)
    report = {
        "engine_version": "v8.0-planetary-intelligence",
        "checked_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_entities": total_entities,
        "total_live_opportunities": total_live_opps,
        "master_graph_edges_count": graph_edges_count,
        "completeness_score_pct": completeness_pct,
        "avg_extraction_confidence": avg_conf,
        "expired_leak_count": expired_leaks,
        "duplicate_key_count": duplicate_key_count,
        "countries_covered": countries_covered,
        "provider_diversity_count": provider_diversity,
        "health_status": "HEALTHY" if healthy else "DEGRADED",
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"[dq-monitor-v8] status={report['health_status']} entities={total_entities} opps={total_live_opps} leaks={expired_leaks} dups={duplicate_key_count}")
    return report


if __name__ == "__main__":
    evaluate_data_quality()
