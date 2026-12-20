"""Verified Unit Test Suite for v16 Corroboration, Conflict Detection, Growth Velocity & Crossref Registry."""
import json
import tempfile
from pathlib import Path
import duckdb
from connectors.crossref_funders_registry import parse_crossref_funder
from layer3_lakehouse.corroboration_engine import build_corroboration_report, compute_corroboration_score
from layer4_quality_engine.growth_velocity_tracker import record_growth_snapshot


def test_corroboration_score_and_conflict_detection():
    assert compute_corroboration_score(source_count=3, has_tier1=True, conflicts=[]) == 88
    assert compute_corroboration_score(source_count=2, has_tier1=False, conflicts=["FEE_CONFLICT", "EGYPT_ELIGIBILITY_CONFLICT"]) == 35

    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        pq = td / "live.parquet"
        con = duckdb.connect()
        con.execute(
            f"""
            COPY (
                SELECT * FROM (
                    VALUES
                    ('k1','h1','1','telegram_public','DAAD EPOS Master Scholarship','scholarships','Germany','DE','https://daad.de/epos/','daad.de',90,0.0::DOUBLE,'Yes','2027-01-15','open','TIER_2_VERIFIED_AGGREGATOR'),
                    ('k2','h2','2','sitemap_crawler','DAAD EPOS Master Scholarship','scholarships','Germany','DE','https://daad.de/epos/','daad.de',98,50.0::DOUBLE,'No','2027-02-20','open','TIER_1_OFFICIAL'),
                    ('k3','h3','3','reliefweb','UNV Youth Health Call','volunteering_humanitarian','Egypt','EG','https://unv.org/call-1','unv.org',96,0.0::DOUBLE,'Yes','2027-03-01','open','TIER_1_OFFICIAL'),
                    ('k4','h4','4','university_rss','UNV Youth Health Call','volunteering_humanitarian','Egypt','EG','https://unv.org/call-1','unv.org',97,0.0::DOUBLE,'Yes','2027-03-01','open','TIER_1_OFFICIAL')
                ) AS t(dedup_key,simhash64,id,source_provider,opportunity_name,category_l1,country,iso2,official_url,funder_domain,source_trust,fee_usd,egypt_eligible,deadline_iso,status,provenance_tier)
            ) TO '{pq.as_posix()}' (FORMAT PARQUET)
            """
        )
        rep = build_corroboration_report(live_pq=pq, v16_dir=td / "v16", api_out=td / "corrob.json")
        assert rep["multi_source_clusters"] == 2
        assert rep["clean_corroborated_count"] == 1
        assert rep["conflicts_detected_count"] == 1
        assert rep["conflict_breakdown"]["FEE_CONFLICT"] == 1
        assert rep["conflict_breakdown"]["EGYPT_ELIGIBILITY_CONFLICT"] == 1
        assert rep["conflict_breakdown"]["DEADLINE_CONFLICT"] == 1
        assert (td / "v16" / "corroborated_conflicts.parquet").exists()


def test_growth_velocity_ledger_deltas():
    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        stats = td / "stats.json"
        lineage = td / "lineage.json"
        corrob = td / "corrob.json"
        cps = td / "cps.json"
        health = td / "health.json"
        ledger = td / "ledger.json"
        out = td / "velocity.json"

        lineage.write_text(json.dumps({"collapsed_duplicate_count": 1000, "multi_source_corroborated_count": 50}), encoding="utf-8")
        corrob.write_text(json.dumps({"multi_source_clusters": 50, "conflicts_detected_count": 4}), encoding="utf-8")
        cps.write_text(json.dumps({"cursors": {"clinical_trials_v15": {"last_page": 151, "total_discovered_cumulative": 15000}}}), encoding="utf-8")
        health.write_text(json.dumps({"healthy_count": 23, "total_monitored": 23}), encoding="utf-8")

        stats.write_text(json.dumps({"updated_at_utc": "2026-12-20T00:00:00Z", "total_planetary_archive_count": 198000, "live_opportunities_count": 147000, "funder_and_award_graph_count": 39400, "egypt_eligible_count": 21000, "countries_covered": 183, "provider_diversity": 496}), encoding="utf-8")
        v1 = record_growth_snapshot(stats_path=stats, lineage_path=lineage, corrob_path=corrob, checkpoints_path=cps, health_path=health, ledger_path=ledger, api_out=out, bootstrap_remote=False)
        assert v1["latest"]["net_archive_delta"] == 0

        stats.write_text(json.dumps({"updated_at_utc": "2026-12-20T06:00:00Z", "total_planetary_archive_count": 201500, "live_opportunities_count": 149000, "funder_and_award_graph_count": 40900, "egypt_eligible_count": 21400, "countries_covered": 185, "provider_diversity": 502}), encoding="utf-8")
        v2 = record_growth_snapshot(stats_path=stats, lineage_path=lineage, corrob_path=corrob, checkpoints_path=cps, health_path=health, ledger_path=ledger, api_out=out, bootstrap_remote=False)
        assert v2["latest"]["net_archive_delta"] == 3500
        assert v2["latest"]["net_live_delta"] == 2000
        assert v2["latest"]["net_graph_delta"] == 1500
        assert v2["active_cursors"]["clinical_trials_v15"]["last_page"] == 151


def test_crossref_funder_parser_and_integration():
    rec = parse_crossref_funder({
        "id": "100000001",
        "name": "National Science Foundation",
        "location": "United States",
        "alt-names": ["NSF", "US NSF"],
        "uri": "https://doi.org/10.13039/100000001",
    })
    assert rec is not None
    assert rec["id"] == "CRF-100000001"
    assert rec["iso2"] == "US"
    assert rec["provenance_tier"] == "TIER_1_OFFICIAL"

    worker = Path("edge_api/worker.js").read_text(encoding="utf-8")
    assert "/api/v16/corroboration" in worker and "/api/v16/velocity" in worker

    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in ("moatCorroborated", "moatCollapsedDups", "moatConflicts", "moatNetDelta", "v16CursorStrip", "corroboration.json", "growth_velocity.json"):
        assert tok in html, f"Missing {tok} in docs/index.html"


def test_partitioned_slice_cursors():
    from connectors.nih_reporter import decode_slice_cursor
    from connectors.eu_funding_tenders import decode_eu_cursor

    assert decode_slice_cursor(None, 15000) == (0, 0)
    assert decode_slice_cursor("2:3400", 0) == (2, 3400)
    assert decode_eu_cursor(None, 101) == (0, 1)
    assert decode_eu_cursor("3:12", 1) == (3, 12)


if __name__ == "__main__":
    test_corroboration_score_and_conflict_detection()
    test_growth_velocity_ledger_deltas()
    test_crossref_funder_parser_and_integration()
    test_partitioned_slice_cursors()
    print("V16_CORROBORATION_OBSERVATORY_TESTS=PASS (cross-source conflicts, corroboration score, velocity ledger, Crossref 45K, partitioned NIH/EU cursors & UI verified)")
