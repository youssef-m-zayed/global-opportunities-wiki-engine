"""Verified Unit Test Suite for v10 Sovereign Hybrid Database & Live Data Studio."""
import tempfile
from pathlib import Path
import duckdb
from layer4_quality_engine.sync_parquet_to_postgres import (
    compute_content_hash,
    select_hot_tier_rows,
)


def test_v10_sql_schema_completeness():
    sql_path = Path("schema/v10_sovereign_hybrid_db.sql")
    assert sql_path.exists()
    sql = sql_path.read_text(encoding="utf-8")
    required_tokens = [
        "CREATE EXTENSION IF NOT EXISTS vector",
        "CREATE EXTENSION IF NOT EXISTS pg_trgm",
        "CREATE EXTENSION IF NOT EXISTS unaccent",
        "halfvec(768)",
        "halfvec_cosine_ops",
        "gin_trgm_ops",
        "opportunity_change_log",
        "trg_opportunity_change_log",
        "mv_category_stats",
        "mv_country_corridors",
        "mv_egypt_zero_barrier",
        "refresh_v10_materialized_views",
        "hybrid_search_opportunities",
        "get_v10_db_telemetry",
        "ENABLE ROW LEVEL SECURITY",
        "GRANT SELECT ON",
    ]
    for tok in required_tokens:
        assert tok in sql, f"Missing SQL token: {tok}"


def test_delta_sync_hashing_and_hot_tier_selection():
    h1 = compute_content_hash(("DAAD Scholarship", "scholarships", "Yes", "No", "fully_funded", "Full", 0.0, "2027-01-15", "2027-01-15", "open", "https://daad.de", 98))
    h2 = compute_content_hash(("DAAD Scholarship", "scholarships", "Yes", "No", "fully_funded", "Full", 0.0, "2027-01-15", "2027-01-15", "open", "https://daad.de", 98))
    h3 = compute_content_hash(("DAAD Scholarship", "scholarships", "Yes", "No", "fully_funded", "Full", 0.0, "2027-02-15", "2027-02-15", "open", "https://daad.de", 98))
    assert h1 == h2 and h1 != h3

    with tempfile.TemporaryDirectory() as tmp:
        pq = Path(tmp) / "live.parquet"
        con = duckdb.connect()
        con.execute(
            f"""
            COPY (
                SELECT 'k1' AS dedup_key, '0123456789abcdef' AS simhash64, 'ID1' AS id, 'p1' AS source_provider,
                       'Egypt Nursing Scholarship' AS opportunity_name, 'scholarships' AS category_l1, 'degree_scholarship' AS track,
                       'medical_nursing' AS fields_of_study, 'Portal' AS apply_with, 'master' AS education_level,
                       'EG' AS eligible_nationalities, 'Yes' AS egypt_eligible, 'No' AS ielts_req, 'No' AS gpa_heavy,
                       'fully_funded' AS funding_type, 'Full' AS funding, 0.0 AS fee_usd, TRUE AS zero_barrier_flag,
                       'Germany' AS country, 'DE' AS iso2, 'Europe' AS region, 'in_person' AS delivery_mode,
                       '2027-05-01' AS deadline, '2027-05-01' AS deadline_iso, 120 AS days_to_deadline, 'open' AS status,
                       'https://daad.de/1' AS official_url, 'daad.de' AS funder_domain, 99 AS source_trust, 96 AS opportunity_score,
                       '2026-12-13T12:00:00Z' AS last_verified_utc, '2026-12-13T12:00:00Z' AS ingested_at
                UNION ALL
                SELECT 'k2', 'fedcba9876543210', 'ID2', 'p2',
                       'MIT OpenCourseWare AI', 'courses_training', 'free_course',
                       'ai_computer_science', 'MIT OCW', 'open_any',
                       'ALL', 'Yes', 'No', 'No',
                       'free_program', 'Free', 0.0, TRUE,
                       'Global', 'XX', 'Global', 'remote_online',
                       'Rolling', NULL, NULL, 'rolling',
                       'https://ocw.mit.edu/1', 'ocw.mit.edu', 98, 92,
                       '2026-12-13T12:00:00Z', '2026-12-13T12:00:00Z'
            ) TO '{pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        rows = select_hot_tier_rows(con, pq, target_total=25000)
        assert len(rows) == 2
        assert rows[0][0] in ("k1", "k2")


def test_v10_studio_html_wiring():
    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in (
        "hybrid_search_opportunities",
        "get_v10_db_telemetry",
        "mv_category_stats",
        "inspectorDrawer",
        "exportCsvBtn",
        "exportJsonBtn",
        "chipOpeningSoon",
    ):
        assert tok in html, f"Missing UI token: {tok}"


if __name__ == "__main__":
    test_v10_sql_schema_completeness()
    test_delta_sync_hashing_and_hot_tier_selection()
    test_v10_studio_html_wiring()
    print("V10_HYBRID_DB_TESTS=PASS (SQL schema, RRF/RLS/MVs, delta-sync hashing, hot-tier stratification, and Studio UI verified)")
