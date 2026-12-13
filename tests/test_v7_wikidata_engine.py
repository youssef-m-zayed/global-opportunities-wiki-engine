"""Verified Unit Test Suite for v7 Sovereign Wikidata Knowledge Graph Engine."""
import json
import tempfile
from pathlib import Path
import duckdb
from layer2_deep_extractor.eligibility_extractor import extract_eligibility_from_html
import layer3_lakehouse.export_wikidata_parquet as exporter


def test_v7_sql_schema_tables():
    sql_path = Path("schema/wikidata_opportunities_v7.sql")
    assert sql_path.exists(), "Missing schema/wikidata_opportunities_v7.sql"
    sql_text = sql_path.read_text(encoding="utf-8")
    required_tables = [
        "organizations",
        "program_entities",
        "program_cycles",
        "eligibility_rules",
        "entity_revisions",
        "longtail_monitors",
        "community_outcomes",
        "verification_signals",
    ]
    for tbl in required_tables:
        assert f"CREATE TABLE IF NOT EXISTS {tbl}" in sql_text, f"Missing table {tbl}"
    assert "CREATE EXTENSION IF NOT EXISTS vector" in sql_text
    assert "USING GIN" in sql_text
    assert "USING hnsw" in sql_text


def test_eligibility_extractor_on_sample_html():
    sample_html = """
    <html><head><title>Global Excellence Master Scholarship 2026-2027</title><script>var ignore=1;</script></head>
    <body>
      <h1>Global Excellence Master Scholarship</h1>
      <p>Open to international students from all nationalities aged 18 to 35 years.</p>
      <p>Applicants must hold a Bachelor's degree with a minimum GPA of 85% and apply for a Master or PhD program.</p>
      <p>English proficiency: Medium of Instruction (MOI) certificate is accepted in lieu of IELTS.</p>
      <p>Benefits: 100% tuition waiver (fully funded), monthly stipend of $1,200 per month, round-trip airfare, accommodation in university dormitory, and comprehensive health insurance.</p>
      <p>Required documents: Official academic transcript, Curriculum Vitae (CV), two letters of recommendation, motivation letter, and valid passport copy.</p>
    </body></html>
    """
    rule = extract_eligibility_from_html(
        sample_html,
        url="https://example.edu/global-excellence",
        title="Global Excellence Master Scholarship",
        slug="global-excellence-master",
    )
    assert rule["min_age"] == 18, rule
    assert rule["max_age"] == 35, rule
    assert rule["min_gpa_percent"] == 85.0, rule
    assert rule["english_test_policy"] == "moi_accepted", rule
    assert rule["tuition_pct"] == 100, rule
    assert rule["monthly_stipend_usd"] == 1200, rule
    assert rule["flights_covered"] is True, rule
    assert rule["housing_covered"] is True, rule
    assert rule["health_insurance_covered"] is True, rule
    assert "bachelor" in rule["allowed_current_degrees"], rule
    assert "master" in rule["target_degrees"], rule
    for doc in ("transcript", "cv_resume", "recommendation_letters", "motivation_letter", "passport"):
        assert doc in rule["required_documents"], (doc, rule["required_documents"])
    assert len(rule["evidence_quotes"]) >= 4, rule["evidence_quotes"]
    assert rule["extraction_method"] == "rule_parser"
    assert rule["extraction_confidence"] >= 0.70, rule["extraction_confidence"]
    return rule


def test_wikidata_parquet_exporter(sample_rule: dict):
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        rules_ndjson = tmp_path / "v7_eligibility_rules.ndjson"
        rules_ndjson.write_text(json.dumps(sample_rule) + "\n", encoding="utf-8")

        v7_dir = tmp_path / "lakehouse_v7"
        docs_dir = tmp_path / "docs_data"

        orig_rules = exporter.RULES_NDJSON
        orig_v7 = exporter.V7_DIR
        orig_docs = exporter.DOCS_DATA_DIR
        try:
            exporter.RULES_NDJSON = rules_ndjson
            exporter.V7_DIR = v7_dir
            exporter.DOCS_DATA_DIR = docs_dir
            stats = exporter.export_v7_lakehouse()
        finally:
            exporter.RULES_NDJSON = orig_rules
            exporter.V7_DIR = orig_v7
            exporter.DOCS_DATA_DIR = orig_docs

        con = duckdb.connect()
        for tbl in ("organizations", "program_entities", "program_cycles", "eligibility_rules"):
            pq = v7_dir / f"{tbl}.parquet"
            assert pq.exists() and pq.stat().st_size > 0, f"Missing/empty {pq}"
            cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq.as_posix()}')").fetchone()[0]
            assert cnt >= 1, f"Empty rows in {tbl}"

        jsonld = json.loads((docs_dir / "entities_jsonld.json").read_text(encoding="utf-8"))
        assert jsonld["@context"] == "https://schema.org"
        assert len(jsonld["@graph"]) >= 60, len(jsonld["@graph"])
        assert stats["program_entities_count"] >= 60, stats
        assert stats["eligibility_rules_count"] == 1, stats


if __name__ == "__main__":
    test_v7_sql_schema_tables()
    rule = test_eligibility_extractor_on_sample_html()
    test_wikidata_parquet_exporter(rule)
    print("V7_WIKIDATA_ENGINE_TESTS=PASS (SQL schema, hybrid extractor, 4 Parquet tables, and JSON-LD verified)")
