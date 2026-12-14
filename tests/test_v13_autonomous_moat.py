"""Verified Unit Test Suite for v13 Sovereign Autonomous Infrastructure (6 Moats + Phase 1)."""
import json
import tempfile
from pathlib import Path
from connectors.google_sheet_master_bridge import fetch_sheet_csv_rows, load_drive_deep_sync_records
from connectors.nsf_awards_harvester import parse_nsf_award
from connectors.openalex_planetary_awards import parse_openalex_award, parse_openalex_funder
from layer2_deep_extractor.autonomous_source_discoverer import extract_frontier_candidates
from layer3_lakehouse.export_open_api_v1 import export_open_api_v1
from layer3_lakehouse.revision_diff_engine import build_revisions, compute_revision_hash, diff_snapshots
from layer4_quality_engine.connector_health_watchdog import update_connector_health
from layer4_quality_engine.graph_trust_rank import compute_pagerank_trust, evaluate_scam_risk_flags


def test_phase1_drive_deep_sync_and_sheet_bridge():
    seeds = json.loads(Path("data/drive_deep_sync_seeds.json").read_text(encoding="utf-8"))
    assert len(seeds) == 27, len(seeds)
    assert len({s["id"] for s in seeds}) == 27
    recs = load_drive_deep_sync_records()
    assert len(recs) == 27
    assert all(r["source_provider"] == "drive_deep_sync" for r in recs)
    assert all(r["egypt_eligible"] == "Yes" for r in recs)
    assert all(r["provenance_tier"] == "TIER_1_OFFICIAL" for r in recs)
    # Invalid / empty CSV URL must fail closed without raising
    assert fetch_sheet_csv_rows("") == []


def test_moat1_revision_diff_engine():
    r_prev = {"dedup_key": "k1", "opportunity_name": "DAAD", "deadline": "2026-10-15", "funding_type": "fully_funded", "fee_usd": 0.0, "ielts_req": "No", "gpa_heavy": "No", "official_url": "https://daad.de", "status": "open"}
    r_curr = {**r_prev, "deadline": "2027-10-15", "provenance_tier": "TIER_1_OFFICIAL"}
    assert compute_revision_hash(r_prev) != compute_revision_hash(r_curr)
    diffs = diff_snapshots([r_curr], [r_prev], now_iso="2026-12-14T00:00:00Z")
    assert len(diffs) == 1
    assert "deadline" in json.loads(diffs[0]["changed_fields"])
    assert diffs[0]["predicted_next_open_month"] == 7
    assert diffs[0]["cycle_stability_score"] >= 80

    # Round-trip Parquet check when detected_at/deadline_iso exist as TIMESTAMP/DATE columns
    import duckdb
    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        live_pq = td / "live.parquet"
        prev_pq = td / "prev.parquet"
        arch_dir = td / "archive"
        api_dir = td / "api"
        con = duckdb.connect()
        con.execute(f"COPY (SELECT 'k1' AS dedup_key, 'DAAD' AS opportunity_name, 'daad' AS source_provider, '2026-10-15' AS deadline, DATE '2026-10-15' AS deadline_iso, 'fully_funded' AS funding_type, 0.0 AS fee_usd, 'No' AS ielts_req, 'No' AS gpa_heavy, 'https://daad.de' AS official_url, 'open' AS status) TO '{prev_pq.as_posix()}' (FORMAT PARQUET)")
        con.execute(f"COPY (SELECT 'k1' AS dedup_key, 'DAAD' AS opportunity_name, 'daad' AS source_provider, '2027-10-15' AS deadline, DATE '2027-10-15' AS deadline_iso, 'fully_funded' AS funding_type, 0.0 AS fee_usd, 'No' AS ielts_req, 'No' AS gpa_heavy, 'https://daad.de' AS official_url, 'open' AS status) TO '{live_pq.as_posix()}' (FORMAT PARQUET)")
        import layer3_lakehouse.revision_diff_engine as rde
        old_prev_dir = rde.PREV_DIR
        rde.PREV_DIR = td / "none"
        try:
            res1 = build_revisions(live_pq=live_pq, prev_pq=prev_pq, archive_dir=arch_dir, api_dir=api_dir)
            assert res1["new_diffs_this_run"] == 1 and res1["total_immutable_revisions"] >= 1
            rde.PREV_DIR = arch_dir
            res2 = build_revisions(live_pq=live_pq, prev_pq=prev_pq, archive_dir=arch_dir, api_dir=api_dir)
            assert res2["new_diffs_this_run"] == 1 and res2["total_immutable_revisions"] >= res1["total_immutable_revisions"]
        finally:
            rde.PREV_DIR = old_prev_dir


def test_moat2_openalex_and_nsf_parsers():
    fnd = parse_openalex_funder({"id": "https://openalex.org/F432", "display_name": "Wellcome Trust", "country_code": "GB", "homepage_url": "https://wellcome.org", "grants_count": 5000})
    assert fnd and fnd["category_l1"] == "funder_graph" and fnd["provenance_tier"] == "TIER_1_OFFICIAL"
    awd = parse_openalex_award({"id": "https://openalex.org/A999", "display_name": "Global AI Research Fellowship", "funder": {"display_name": "NSF", "country_code": "US"}, "landing_page_url": "https://nsf.gov/awd/1", "amount": 250000, "currency": "USD"})
    assert awd and awd["provenance_tier"] == "TIER_1_OFFICIAL"
    nsf = parse_nsf_award({"id": "2501234", "title": "Graduate Research Fellowship in Bioengineering", "awardeeName": "MIT", "fundsObligatedAmt": "159000", "expDate": "08/31/2028", "awardeeCountryCode": "US", "fundProgramName": "GRFP"})
    assert nsf and nsf["restricted_domestic"] is True and nsf["egypt_eligible"] == "No"


def test_moat3_autonomous_bfs_discovery():
    html = """
    <a href="https://mit.edu/fellowships/aid">MIT Fellowship Portal</a>
    <a href="https://doubleclick.net/ad">Ad</a>
    <a href="https://example-pay-to-apply.org/guarantee">Guaranteed Visa Pay To Apply</a>
    <a href="https://ec.europa.eu/erasmus/feed.xml">Erasmus RSS</a>
    """
    cands, spams = extract_frontier_candidates("https://daad.de/", html)
    domains = {c["domain"] for c in cands}
    assert "mit.edu" in domains and "ec.europa.eu" in domains
    assert "doubleclick.net" in spams


def test_moat4_watchdog_quarantine():
    with tempfile.TemporaryDirectory() as tmp:
        st = Path(tmp) / "health.json"
        dh = Path(tmp) / "docs_health.json"
        ah = Path(tmp) / "api_health.json"
        for _ in range(3):
            rep = update_connector_health(
                connector_runs={
                    "good_conn": {"yield_count": 50, "http_error_rate": 0.0, "tier1_ratio": 0.9},
                    "broken_conn": {"yield_count": 0, "http_error_rate": 1.0, "tier1_ratio": 0.0},
                },
                state_path=st,
                docs_out=dh,
                api_out=ah,
            )
        assert rep["overall_status"] == "DEGRADED_PARTIAL"
        assert "broken_conn" in rep["quarantined_connectors"]
        assert rep["connectors"]["good_conn"]["status"] == "healthy"


def test_moat5_and_moat6_trustrank_openapi_and_sql():
    ranks = compute_pagerank_trust([("org_daad.de", "opp_1", 1.0), ("org_mit.edu", "opp_2", 1.0)], {"org_daad.de", "org_mit.edu"})
    assert ranks["opp_1"] > 0 and ranks["opp_2"] > 0
    flags = evaluate_scam_risk_flags({"opportunity_name": "Pay to apply Visa", "official_url": "http://shady-blog.biz/apply", "fee_usd": 50, "provenance_tier": "TIER_3_COMMUNITY_LEAD"})
    assert "nonzero_fee_non_official_domain" in flags and "suspicious_payment_phrase" in flags

    with tempfile.TemporaryDirectory() as tmp:
        api_dir = Path(tmp) / "api_v1"
        res = export_open_api_v1(live_pq=Path("data/lakehouse/live_opportunities.parquet"), trust_pq=Path("data/lakehouse/v13/trust_scores.parquet"), api_dir=api_dir)
        assert (api_dir / "stats.json").exists()
        assert isinstance(res, dict)

    sql = Path("schema/v13_autonomous_moat.sql").read_text(encoding="utf-8")
    for tok in ("opportunity_revisions", "trust_rank", "scam_risk_flags", "provenance_tier", "predicted_next_open_month"):
        assert tok in sql, f"Missing v13 SQL token: {tok}"

    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in ("moatAutoDiscovered", "moatRevisions", "moatWatchdog", "Tier 1 Official", "opportunity_revisions"):
        assert tok in html, f"Missing v13 UI token: {tok}"


if __name__ == "__main__":
    test_phase1_drive_deep_sync_and_sheet_bridge()
    test_moat1_revision_diff_engine()
    test_moat2_openalex_and_nsf_parsers()
    test_moat3_autonomous_bfs_discovery()
    test_moat4_watchdog_quarantine()
    test_moat5_and_moat6_trustrank_openapi_and_sql()
    print("V13_AUTONOMOUS_MOAT_TESTS=PASS (Phase 1 27 seeds + All 6 Sovereign Moats + SQL & UI verified)")
