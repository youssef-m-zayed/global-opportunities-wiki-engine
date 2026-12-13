"""Verified Unit Test Suite for v11 Autonomous Self-Evolving Precision Engine."""
from pathlib import Path
from connectors.common import build_record
from layer4_quality_engine.classifier_and_scorer import enrich_record
from layer4_quality_engine.relevance_auditor import GOLDEN_QUERIES, evaluate_query_rows


def test_v11_clinical_quarantine_and_domestic_flagging():
    clin = enrich_record(
        build_record(
            source_id="LEGACY-999",
            title="Comparing of Using Interactive E-books and Traditional Education Methods for Nursing Students",
            country="Global",
            iso2="XX",
            region="Global",
            track="research_grant",
            apply_with="Trial",
            funding="Sponsored Clinical Study",
            deadline="2027-07-01",
            official_url="https://clinicaltrials.gov/study/NCT06598930",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Verify",
            source_trust=99,
        )
    )
    assert clin["category_l1"] == "research_clinical", clin
    assert clin["opportunity_type"] == "clinical_trial", clin
    assert clin["opportunity_score"] <= 65, clin
    assert clin["zero_barrier_flag"] is False, clin

    mil = enrich_record(
        build_record(
            source_id="GRANTS-DOD-1",
            title="Naval Medical Research Center: Research and Development of Operational Issues",
            country="United States",
            iso2="US",
            region="North America",
            track="research_grant",
            apply_with="Grants.gov",
            funding="Federal Grant",
            deadline="2027-08-01",
            official_url="https://grants.gov/view/123",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Verify",
            source_trust=98,
        )
    )
    assert mil["restricted_domestic"] is True, mil
    assert mil["opportunity_type"] == "domestic_grant", mil
    assert mil["egypt_eligible"] == "No", mil
    assert mil["opportunity_score"] <= 70, mil
    assert mil["zero_barrier_flag"] is False, mil


def test_v11_sql_precision_and_autonomy_schema():
    sql = Path("schema/v11_precision_and_autonomy.sql").read_text(encoding="utf-8")
    for tok in (
        "restricted_domestic",
        "opportunity_type",
        "system_telemetry_snapshot",
        "refresh_v11_evolution_snapshot",
        "get_v11_evolution_telemetry",
        "hybrid_search_opportunities",
        "intent_scholarship",
        "websearch_to_tsquery",
    ):
        assert tok in sql, f"Missing v11 SQL token: {tok}"


def test_v11_relevance_auditor_evaluator():
    assert len(GOLDEN_QUERIES) == 10
    good_rows = [
        {"dedup_key": "1", "opportunity_name": "Egypt Nursing Scholarship", "category_l1": "scholarships", "restricted_domestic": False, "fee_usd": 0},
        {"dedup_key": "2", "opportunity_name": "WHO Nursing Fellowship", "category_l1": "fellowships_exchanges", "restricted_domestic": False, "fee_usd": 0},
        {"dedup_key": "3", "opportunity_name": "Open Medical Course", "category_l1": "courses_training", "restricted_domestic": False, "fee_usd": 0},
    ]
    pass_res = evaluate_query_rows(GOLDEN_QUERIES[0], good_rows)
    assert pass_res["passed"] is True, pass_res

    bad_rows = [
        {"dedup_key": "c1", "opportunity_name": "Evaluating Pulmonary Trial", "category_l1": "research_clinical", "restricted_domestic": False, "fee_usd": 0},
        {"dedup_key": "m1", "opportunity_name": "Naval Medical Research Center", "category_l1": "grants_funding", "restricted_domestic": True, "fee_usd": 0},
    ]
    fail_res = evaluate_query_rows(GOLDEN_QUERIES[0], bad_rows)
    assert fail_res["passed"] is False and "clinical_leak=1" in fail_res["reasons"], fail_res


def test_v11_studio_ui_features():
    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in (
        "get_v11_evolution_telemetry",
        "relevance_benchmark.json",
        "profilePanelBody",
        "computeProfileFit",
        "sortBestFitBtn",
        "systemEvolutionPanel",
        "gow_v11_profile",
    ):
        assert tok in html, f"Missing v11 UI token: {tok}"


if __name__ == "__main__":
    test_v11_clinical_quarantine_and_domestic_flagging()
    test_v11_sql_precision_and_autonomy_schema()
    test_v11_relevance_auditor_evaluator()
    test_v11_studio_ui_features()
    print("V11_PRECISION_ENGINE_TESTS=PASS (quarantine, domestic flag, intent SQL, 10-query gate, and Profile Fit UI verified)")
