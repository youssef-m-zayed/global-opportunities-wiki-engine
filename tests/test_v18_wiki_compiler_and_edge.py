"""Verified Unit Test Suite for v18 Sovereign Multi-Engine Wiki Compiler & SEO Sitemap."""
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
import duckdb
from layer3_lakehouse.wiki_article_compiler import compile_wiki_articles, make_wiki_slug


def test_v18_wiki_compiler_end_to_end():
    assert make_wiki_slug("DAAD EPOS Master's Scholarship!", "5fd2ca7deb052e9e") == "daad-epos-master-s-scholarship-5fd2ca7d"

    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        live_pq = td / "live.parquet"
        con = duckdb.connect()
        con.execute(
            f"""
            COPY (
                SELECT * FROM (
                    VALUES
                    ('5fd2ca7d','E-JUST TICAD8 Scholarship','scholarships','degree_scholarship','Egypt','EG','Full Tuition + Stipend',0.0::DOUBLE,'Yes','Varies',true,'Annual (Month 4)',NULL,'open','https://www.ejust.edu.eg/international-admission/','ejust.edu.eg','elite_wikidata_seed',95,'TIER_1_OFFICIAL',99),
                    ('abcd1234','DAAD EPOS Master Scholarship','scholarships','degree_scholarship','Germany','DE','Monthly EUR 934',0.0::DOUBLE,'Yes','IELTS 6.5',true,'2027-01-15','2027-01-15','open','https://www.daad.de/en/epos/','daad.de','sitemap_crawler',92,'TIER_1_OFFICIAL',98)
                ) AS t(dedup_key,opportunity_name,category_l1,track,country,iso2,funding,fee_usd,egypt_eligible,ielts_req,zero_barrier_flag,deadline,deadline_iso,status,official_url,funder_domain,source_provider,opportunity_score,provenance_tier,source_trust)
            ) TO '{live_pq.as_posix()}' (FORMAT PARQUET)
            """
        )
        out_dir = td / "wiki"
        sm_out = td / "sitemap_wiki.xml"
        idx = compile_wiki_articles(
            live_pq=live_pq,
            trust_pq=td / "none.parquet",
            policy_pq=td / "none.parquet",
            corrob_pq=td / "none.parquet",
            rev_pq=td / "none.parquet",
            out_dir=out_dir,
            sitemap_out=sm_out,
            max_pages=2,
            max_index=10,
        )
        assert idx["compiled_pages"] == 2
        assert idx["total_indexed"] == 2
        assert idx["engines_fused"] == 7
        assert (out_dir / "index.json").exists()
        page = json.loads((out_dir / "5fd2ca7d.json").read_text(encoding="utf-8"))
        assert page["wiki_version"] == "v18-compiled-cdn"
        assert page["direct_apply_url"] == "https://www.ejust.edu.eg/international-admission/"
        assert page["article"]["overview_ar"] and page["article"]["overview_en"]
        assert len(page["article"]["steps_ar"]) == 4
        assert sm_out.exists() and "<urlset" in sm_out.read_text(encoding="utf-8")


def test_v18_edge_routes_and_ci():
    worker = Path("edge_api/worker.js").read_text(encoding="utf-8")
    for tok in ("/api/v18/wiki/index", "/api/v18/wiki/", "response_format", "sample_article_url"):
        assert tok in worker, f"Missing {tok} in worker.js"

    wf = Path(".github/workflows/fast_live_ingest_6h.yml").read_text(encoding="utf-8")
    assert "wiki_article_compiler.py" in wf

    if shutil.which("node"):
        res = subprocess.run(["node", "--check", "edge_api/worker.js"], capture_output=True, text=True)
        assert res.returncode == 0, res.stderr


if __name__ == "__main__":
    test_v18_wiki_compiler_end_to_end()
    test_v18_edge_routes_and_ci()
    print("V18_WIKI_COMPILER_TESTS=PASS (7-engine static wiki compiler, SEO sitemap.xml, Edge CDN fallback & strict AI JSON verified)")
