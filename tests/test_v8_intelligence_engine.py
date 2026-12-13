"""Verified Unit Test Suite for v8 Planetary Opportunity Intelligence Engine."""
import json
import tempfile
from datetime import date
from pathlib import Path
import duckdb
from seeds.seed_validator import validate_seeds
from layer2_deep_extractor.deep_crawler import (
    discover_high_signal_sublinks,
    extract_clean_html_text,
    extract_pdf_text,
)
from layer2_deep_extractor.eligibility_extractor import (
    extract_eligibility_from_html,
    run_extraction_pipeline,
)
import layer3_lakehouse.export_wikidata_parquet as exporter
from layer3_lakehouse.entity_resolver import (
    build_master_graph_and_calendar,
    compute_predictive_dates,
)
from layer4_quality_engine.data_quality_monitor import evaluate_data_quality


def test_seed_validator_500_plus():
    summary = validate_seeds()
    assert summary["total_programs"] >= 500, summary
    assert summary["unique_slugs"] == summary["total_programs"]
    assert summary["unique_urls"] == summary["total_programs"]
    assert summary["countries_represented"] >= 50


def test_deep_crawler_sublinks_and_pdf():
    html = """
    <html><body>
      <script>console.log('ignore')</script>
      <a href="/eligibility-requirements">Eligibility & Requirements</a>
      <a href="/docs/scholarship_guideline_2027.pdf">Download PDF Guideline</a>
      <a href="https://external-site.org/apply">External Link</a>
      <a href="/about-us">About Us</a>
      <a href="/apply-now">Apply Now</a>
      <p>Full tuition and stipend available.</p>
    </body></html>
    """
    links = discover_high_signal_sublinks("https://example.edu/scholarships", html, limit=3)
    assert len(links) == 3, links
    assert all(u.startswith("https://example.edu/") for u in links), links
    assert "Full tuition and stipend available." in extract_clean_html_text(html)
    assert extract_pdf_text(b"%PDF-invalid") == ""


def test_sha256_extraction_cache():
    sample_html = """
    <html><body>
      <h1>Master Fellowship 2027</h1>
      <p>Open to international students aged 20 to 32 with minimum GPA 85%. No IELTS required.</p>
      <p>Benefits: 100% tuition waiver, $1,500 per month stipend, round-trip airfare, accommodation, health insurance.</p>
      <p>Documents: CV, official transcript, two recommendation letters, passport copy.</p>
    </body></html>
    """
    clean = extract_clean_html_text(sample_html)
    with tempfile.TemporaryDirectory() as tmp:
        cache_path = Path(tmp) / "eligibility_cache.json"
        items = [{"slug": "test-fellowship", "target_url": "https://example.edu/fellowship", "canonical_name": "Master Fellowship 2027", "combined_text": clean}]
        r1, hits1 = run_extraction_pipeline(items=items, cache_path=cache_path)
        assert hits1 == 0 and len(r1) == 1
        assert r1[0]["cache_hit"] is False
        assert r1[0]["tuition_pct"] == 100

        r2, hits2 = run_extraction_pipeline(items=items, cache_path=cache_path)
        assert hits2 == 1 and len(r2) == 1
        assert r2[0]["cache_hit"] is True


def test_predictive_calendar_and_graph_and_dq():
    open_d, close_d, prep_d = compute_predictive_dates(10, 2, ref_date=date(2026, 6, 15))
    assert open_d == "2026-10-01", open_d
    assert close_d == "2027-02-28", close_d
    assert prep_d == "2026-09-01", prep_d

    sample_rule = extract_eligibility_from_html(
        "<p>Fully funded master scholarship, no IELTS required, monthly stipend $1,200 per month, airfare, housing, CV, transcript.</p>",
        url="https://www.daad.de/en/studying-in-germany/scholarships/daad-scholarships/",
        title="DAAD EPOS",
        slug="daad-scholarships-germany",
    )

    with tempfile.TemporaryDirectory() as tmp:
        tp = Path(tmp)
        rules_nd = tp / "rules.ndjson"
        rules_nd.write_text(json.dumps(sample_rule) + "\n", encoding="utf-8")
        v7_dir = tp / "v7"
        v8_dir = tp / "v8"
        docs_dir = tp / "docs"
        cal_json = docs_dir / "predictive_calendar.json"
        dq_json = docs_dir / "dq_report.json"

        orig_r, orig_v7, orig_d = exporter.RULES_NDJSON, exporter.V7_DIR, exporter.DOCS_DATA_DIR
        try:
            exporter.RULES_NDJSON = rules_nd
            exporter.V7_DIR = v7_dir
            exporter.DOCS_DATA_DIR = docs_dir
            exporter.export_v7_lakehouse()
        finally:
            exporter.RULES_NDJSON = orig_r
            exporter.V7_DIR = orig_v7
            exporter.DOCS_DATA_DIR = orig_d

        # Create minimal synthetic v6 parquet (no expired grants_gov, 0 dups)
        v6_pq = tp / "live_v6.parquet"
        con = duckdb.connect()
        con.execute(
            f"""
            COPY (
                SELECT
                    'dk1' AS dedup_key, '0123456789abcdef' AS simhash64, 'ID-1' AS id,
                    'daad' AS source_provider, 'DAAD Grant' AS opportunity_name,
                    'scholarships' AS category_l1, 'degree_scholarship' AS track,
                    'all_fields' AS fields_of_study, 'Portal' AS apply_with,
                    'master' AS education_level, 'ALL' AS eligible_nationalities,
                    'Yes' AS egypt_eligible, 'No' AS ielts_req, 'No' AS gpa_heavy,
                    'fully_funded' AS funding_type, 'Full' AS funding, 0.0 AS fee_usd,
                    TRUE AS zero_barrier_flag, 'Germany' AS country, 'DE' AS iso2,
                    'Europe' AS region, 'in_person' AS delivery_mode,
                    '2027-03-01' AS deadline, '2027-03-01' AS deadline_iso,
                    90 AS days_to_deadline, 'open' AS status,
                    'https://www.daad.de/grant' AS official_url, 'daad.de' AS funder_domain,
                    98 AS source_trust, 95 AS opportunity_score
            ) TO '{v6_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

        res = build_master_graph_and_calendar(
            v6_parquet=v6_pq,
            v7_dir=v7_dir,
            v8_dir=v8_dir,
            calendar_out=cal_json,
            ref_date=date(2026, 6, 15),
        )
        assert res["total_graph_edges"] > 1000, res
        assert res["resolved_v6_matches"] >= 1, res
        assert res["recurring_calendar_programs"] >= 500, res

        cal_data = json.loads(cal_json.read_text(encoding="utf-8"))
        assert cal_data["total_recurring_programs"] >= 500
        assert len(cal_data["by_month"]) >= 6

        dq = evaluate_data_quality(v6_parquet=v6_pq, v7_dir=v7_dir, v8_dir=v8_dir, out_path=dq_json)
        assert dq["expired_leak_count"] == 0, dq
        assert dq["duplicate_key_count"] == 0, dq
        assert dq["health_status"] == "HEALTHY", dq


if __name__ == "__main__":
    test_seed_validator_500_plus()
    test_deep_crawler_sublinks_and_pdf()
    test_sha256_extraction_cache()
    test_predictive_calendar_and_graph_and_dq()
    print("V8_INTELLIGENCE_ENGINE_TESTS=PASS (500+ seeds, 1-hop HTML/PDF, SHA-256 cache, graph edges, calendar, and DQ gate verified)")
