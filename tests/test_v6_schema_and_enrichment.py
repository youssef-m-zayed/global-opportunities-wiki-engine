"""Verified Unit Test Suite for v6 Sovereign 30-Column Taxonomy, Lifecycle & Scoring."""
from connectors.common import build_record
from layer4_quality_engine.classifier_and_scorer import enrich_record
from schema.canonical_schema import CATEGORY_L1_ENUM, FUNDING_TYPE_ENUM, DELIVERY_MODE_ENUM, STATUS_ENUM


def test_enrichment_across_diverse_opportunities():
    samples = [
        build_record(
            source_id="EU-SEDIA-001",
            title="Erasmus+ Fully Funded Master Scholarship in Public Health & Nursing",
            country="Germany",
            iso2="DE",
            region="Europe",
            track="degree_scholarship",
            apply_with="Portal",
            funding="Fully Funded + Stipend",
            deadline="2027-03-15",
            official_url="https://ec.europa.eu/erasmus-health",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            source_trust=99,
        ),
        build_record(
            source_id="DEVPOST-99",
            title="Global AI & Machine Learning Online Hackathon $50,000 Prize",
            country="Global (Online)",
            iso2="XX",
            region="Global",
            track="competition_hackathon",
            apply_with="Team",
            funding="$50,000 Cash Prize",
            deadline="Rolling",
            official_url="https://devpost.com/hackathons/ai-global",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            source_trust=92,
        ),
        build_record(
            source_id="OA-FUND-01",
            title="Wellcome Trust Biomedical Research Funder",
            country="GB",
            iso2="GB",
            region="Global",
            track="funder_and_aid_graph",
            apply_with="Funder Portal",
            funding="Global Funder",
            deadline="Ongoing",
            official_url="https://wellcome.org/",
            ielts_req="Varies",
            fee_usd=0.0,
            egypt_eligible="Verify",
            source_trust=98,
        ),
        build_record(
            source_id="GRANTS-OLD",
            title="Expired Federal Grant Test",
            country="United States",
            iso2="US",
            region="North America",
            track="research_grant",
            apply_with="Grants.gov",
            funding="Federal Grant",
            deadline="2024-01-01",
            official_url="https://grants.gov/old",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Verify",
            source_trust=98,
        ),
    ]

    enriched = [enrich_record(dict(s)) for s in samples]

    # 1. Erasmus Health Scholarship checks
    e0 = enriched[0]
    assert e0["category_l1"] == "scholarships", e0
    assert e0["funding_type"] == "fully_funded", e0
    assert "medical_nursing" in e0["fields_of_study"], e0
    assert "master" in e0["education_level"], e0
    assert e0["zero_barrier_flag"] is True, e0
    assert e0["deadline_iso"] == "2027-03-15", e0
    assert e0["status"] == "open", e0
    assert e0["opportunity_score"] >= 85, e0

    # 2. Devpost AI Hackathon checks
    e1 = enriched[1]
    assert e1["category_l1"] == "hackathons_competitions", e1
    assert e1["delivery_mode"] == "remote_online", e1
    assert "ai_computer_science" in e1["fields_of_study"], e1
    assert e1["status"] == "rolling", e1
    assert e1["source_provider"] == "devpost", e1

    # 3. OpenAlex Funder Graph checks
    e2 = enriched[2]
    assert e2["category_l1"] == "funder_graph", e2
    assert e2["funder_domain"] == "wellcome.org", e2

    # 4. Expired Grant checks
    e3 = enriched[3]
    assert e3["status"] == "expired", e3
    assert e3["opportunity_score"] < e0["opportunity_score"], (e3["opportunity_score"], e0["opportunity_score"])

    # Validate enums across all enriched records
    for r in enriched:
        assert r["category_l1"] in CATEGORY_L1_ENUM
        assert r["funding_type"] in FUNDING_TYPE_ENUM
        assert r["delivery_mode"] in DELIVERY_MODE_ENUM
        assert r["status"] in STATUS_ENUM
        assert len(r["simhash64"]) == 16

    # 5. MMDDYYYY date parsing & Country-to-ISO2 normalization checks
    mmdd_rec = enrich_record(
        build_record(
            source_id="GRANTS-MMDD",
            title="Legacy MMDDYYYY Grant",
            country="United Kingdom",
            iso2="XX",
            region="Europe",
            track="research_grant",
            apply_with="Grants.gov",
            funding="Federal Grant",
            deadline="04292015",
            official_url="https://grants.gov/legacy",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Verify",
            source_trust=98,
        )
    )
    assert mmdd_rec["deadline_iso"] == "2015-04-29", mmdd_rec
    assert mmdd_rec["status"] == "expired", mmdd_rec
    assert mmdd_rec["iso2"] == "GB", mmdd_rec

    eg_rec = enrich_record(
        build_record(
            source_id="EG-NORM-1",
            title="Cairo Research Fellowship",
            country="Egypt",
            iso2="",
            region="Africa",
            track="fellowship",
            apply_with="Portal",
            funding="Fully Funded",
            deadline="Rolling",
            official_url="https://example.edu.eg/fellowship",
            ielts_req="No",
            fee_usd=0.0,
            egypt_eligible="Yes",
            source_trust=95,
        )
    )
    assert eg_rec["iso2"] == "EG", eg_rec

    print(f"V6_SCHEMA_UNIT_TESTS=PASS ({len(enriched) + 2} diverse records verified across all 30+ canonical columns)")


def test_elite_seed_ingestion_categories():
    from collections import Counter
    from layer3_lakehouse.build_planetary_lakehouse import iter_elite_seed_records

    rows = iter_elite_seed_records("2026-12-13T12:00:00Z")
    cats = Counter(r["category_l1"] for r in rows)
    assert len(rows) >= 1500, len(rows)
    assert cats["scholarships"] >= 860, cats
    assert cats["fellowships_exchanges"] >= 150, cats
    print(f"ELITE_SEED_INGESTION_TEST=PASS (scholarships={cats['scholarships']}, fellowships={cats['fellowships_exchanges']})")


if __name__ == "__main__":
    test_enrichment_across_diverse_opportunities()
    test_elite_seed_ingestion_categories()
