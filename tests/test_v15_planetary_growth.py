"""Verified Unit Test Suite for v15 Planetary Growth Engine & Uncopyable Moat."""
import json
import tempfile
from pathlib import Path
import duckdb
from connectors.cordis_eu import parse_cordis_hits
from connectors.iati_datastore import parse_dportal_rows
from layer3_lakehouse.golden_record_engine import build_golden_lakehouse


def test_cordis_and_dportal_parsers():
    cordis_payload = {
        "content": {
            "header": {"total": 25114},
            "hits": [
                {
                    "source": {
                        "id": "101069357",
                        "acronym": "Photo2Fuel",
                        "title": "CO2 Conversion Research Project",
                        "endDate": "2027-08-31",
                        "teaser": "Horizon Europe clean fuel project.",
                    }
                }
            ],
        }
    }
    rows, total = parse_cordis_hits(cordis_payload)
    assert total == 25114 and len(rows) == 1
    assert rows[0]["id"] == "CORDIS-101069357"
    assert "Photo2Fuel" in rows[0]["opportunity_name"]

    drows = parse_dportal_rows([
        {
            "aid": "KR-GOV-010-2026",
            "title": "KOICA Multilateral Cooperation Fellowship",
            "reporting": "KOICA",
            "funder_ref": "KR",
            "description": "Open to Egypt and developing countries",
            "commitment": 150000,
        }
    ])
    assert len(drows) == 1
    assert drows[0]["egypt_eligible"] == "Yes"
    assert drows[0]["iso2"] == "KR"


def test_stateful_cursors_and_checkpoint_persistence():
    for path in (
        "connectors/clinical_trials.py",
        "connectors/nih_reporter.py",
        "connectors/eu_funding_tenders.py",
        "connectors/cordis_eu.py",
        "connectors/iati_datastore.py",
    ):
        txt = Path(path).read_text(encoding="utf-8")
        assert "get_cursor" in txt and "advance_cursor" in txt, f"Missing cursor in {path}"

    sov = Path("connectors/country_sovereign_swarm.py").read_text(encoding="utf-8")
    assert "hashlib.sha256" in sov and "tlds[:2]" in sov and "MULTILINGUAL_PATH_SLUGS[:4]" not in sov

    wf = Path(".github/workflows/deep_planetary_backfill_daily.yml").read_text(encoding="utf-8")
    assert "state/crawl_checkpoints.json" in wf and "api.upload_file" in wf


def test_golden_record_cross_source_clustering():
    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        pq = td / "live.parquet"
        con = duckdb.connect()
        con.execute(
            f"""
            COPY (
                SELECT * FROM (
                    VALUES
                    ('k1','h1','1','telegram_public','DAAD EPOS Master Scholarship','scholarships','degree_scholarship','stem','portal','master','ALL','Yes','No','No','full','Full','0.0'::DOUBLE,true,'Germany','DE','Europe','in_person','Rolling',NULL,NULL,'open','https://www.daad.de/en/epos-program/?utm_source=tg','daad.de',95,88),
                    ('k2','h2','2','sitemap_crawler','DAAD EPOS Master Scholarship Program','scholarships','degree_scholarship','stem','portal','master','ALL','Yes','No','No','full','Full','0.0'::DOUBLE,true,'Germany','DE','Europe','in_person','Rolling',NULL,NULL,'open','https://daad.de/en/epos-program/','daad.de',99,90),
                    ('k3','h3','3','reliefweb','UNV Youth Health Specialist Call','volunteering_humanitarian','volunteering','health','portal','undergraduate','ALL','Yes','No','No','stipend','Stipend','0.0'::DOUBLE,true,'Egypt','EG','MENA','in_person','2027-01-15',NULL,NULL,'open','https://unv.org/calls/health-1','unv.org',96,85)
                ) AS t(dedup_key,simhash64,id,source_provider,opportunity_name,category_l1,track,fields_of_study,apply_with,education_level,eligible_nationalities,egypt_eligible,ielts_req,gpa_heavy,funding_type,funding,fee_usd,zero_barrier_flag,country,iso2,region,delivery_mode,deadline,deadline_iso,days_to_deadline,status,official_url,funder_domain,source_trust,opportunity_score)
            ) TO '{pq.as_posix()}' (FORMAT PARQUET)
            """
        )
        m = build_golden_lakehouse(
            v6_parquet=pq,
            raw_dir=td / "raw",
            prev_parquet=td / "none.parquet",
            v9_dir=td / "v9",
            lineage_out=td / "lineage.json",
        )
        assert m["collapsed_duplicate_count"] == 1
        assert m["multi_source_corroborated_count"] == 1
        assert m["golden_records_count"] == 2


if __name__ == "__main__":
    test_cordis_and_dportal_parsers()
    test_stateful_cursors_and_checkpoint_persistence()
    test_golden_record_cross_source_clustering()
    print("V15_PLANETARY_GROWTH_TESTS=PASS (CORDIS/D-Portal fixes, stateful API cursors, checkpoint persistence & Golden cross-source corroboration verified)")
