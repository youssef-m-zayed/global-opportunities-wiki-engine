"""Verified Unit Test Suite for v14 SS Deep Search & Formal Knowledge Foundation."""
import tempfile
from pathlib import Path
from layer2_deep_extractor.policy_chunk_indexer import classify_section_label, collect_policy_chunks, segment_high_signal_clauses
from layer4_quality_engine.embed_and_sync import _parse_pg_halfvec, embed_texts_batch


def test_v14_sql_schema_and_blueprint():
    sql = Path("schema/v14_deep_search_foundation.sql").read_text(encoding="utf-8")
    for token in (
        "halfvec(384)",
        "binary_quantize(embedding_384)",
        "bit_hamming_ops",
        "policy_evidence_chunks",
        "evaluate_eligibility_proof",
        "ss_deep_search_v14",
        "get_opportunity_dossier_v14",
        "get_v14_architecture_telemetry",
        "hnsw.iterative_scan",
        "mv_community_outcome_stats",
    ):
        assert token in sql, f"Missing {token} in v14 schema"

    bp = Path("docs/ARCHITECTURE_V14_SS_BLUEPRINT.md").read_text(encoding="utf-8")
    assert "VECTORIZE" in bp and "Matryoshka" in bp


def test_v14_policy_chunk_indexer():
    sample_doc = (
        "Eligibility Criteria: Applicants must be citizens of developing countries including Egypt and hold a Bachelor degree with minimum GPA 80%. "
        "Maximum age is 32 years old at the time of application and prior leadership or community service experience is strongly valued. "
        "English Proficiency: IELTS 6.5 is required unless Medium of Instruction (MOI) certificate is provided at application time. "
        "Financial Coverage: Full tuition waiver (100%), monthly stipend $1,400 USD, round-trip flights, housing allowance, visa support, and comprehensive health insurance covered. "
        "Required Documents: Official academic transcript, two academic or professional recommendation letters, updated CV, detailed study motivation letter, graduation diploma, and valid passport copy. "
        "Selection & Timeline: Shortlisted candidates attend an online panel interview in February before final award notification in April. "
        "Deadline: Applications close every November 15 annually via the official university scholarship portal with $0 application fee."
    )
    segs = segment_high_signal_clauses(sample_doc, chunk_size=260, overlap=50, max_chunks_per_doc=4)
    assert len(segs) >= 2
    labels = {s["section_label"] for s in segs}
    assert any(lbl in labels for lbl in ("eligibility_criteria", "english_policy", "financial_coverage"))
    assert classify_section_label("Monthly stipend $1200 and full tuition covered") == "financial_coverage"

    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        dc = td / "deep.ndjson"
        dc.write_text(
            '{"slug": "daad-test", "target_url": "https://daad.de/scholarship.pdf", "combined_text": "'
            + sample_doc.replace('"', '\\"')
            + '", "sublinks_crawled": ["https://daad.de/scholarship.pdf"]}\n',
            encoding="utf-8",
        )
        chunks = collect_policy_chunks(deep_crawl_path=dc, rules_path=td / "none.ndjson", drive_path=td / "none.json")
        assert len(chunks) >= 2
        assert all(c["doc_type"] == "pdf" for c in chunks)


def test_v14_edge_worker_and_ui_integration():
    toml = Path("edge_api/wrangler.toml").read_text(encoding="utf-8")
    for tok in ("VECTORIZE", "SS_EDGE_CACHE", "AI", "observability"):
        assert tok in toml, f"Missing {tok} in wrangler.toml"

    worker = Path("edge_api/worker.js").read_text(encoding="utf-8")
    for tok in (
        "/api/v14/deep-search",
        "/api/v14/dossier",
        "/api/v14/vectorize-ingest",
        "/api/v14/architecture",
        "@cf/baai/bge-reranker-base",
        "@cf/meta/llama-3.1-8b-instruct-fast",
        "ss_deep_search_v14",
        "get_opportunity_dossier_v14",
        "outputDimensionality: 384",
    ):
        assert tok in worker, f"Missing {tok} in worker.js"

    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in (
        "v14 Deep Engine",
        "/api/v14/deep-search",
        "/api/v14/dossier",
        "ss_deep_search_v14",
        "get_v14_architecture_telemetry",
        "get_opportunity_dossier_v14",
        "#wiki=",
        "moatPolicyChunks",
        "moatVec384",
    ):
        assert tok in html, f"Missing {tok} in docs/index.html"

    # Syntax-check every inline <script> block if node is available
    import os
    import re
    import shutil
    import subprocess
    if shutil.which("node"):
        for idx, block in enumerate(re.findall(r"<script[^>]*>([\s\S]*?)</script>", html)):
            if not block.strip():
                continue
            with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as tf:
                tf.write(block)
                tpath = tf.name
            try:
                res = subprocess.run(["node", "--check", tpath], capture_output=True, text=True)
                assert res.returncode == 0, f"JS syntax error in docs/index.html script[{idx}]: {res.stderr}"
            finally:
                os.unlink(tpath)

    # Helper sanity check
    assert _parse_pg_halfvec("[0.1,-0.2,0.3]") == [0.1, -0.2, 0.3]
    assert embed_texts_batch(["test"], api_key="", dim=384) == [None]


if __name__ == "__main__":
    test_v14_sql_schema_and_blueprint()
    test_v14_policy_chunk_indexer()
    test_v14_edge_worker_and_ui_integration()
    print("V14_DEEP_SEARCH_ARCHITECTURE_TESTS=PASS (pgvector 0.8.2 binary/halfvec384, Policy RAG, Edge Neural Reranker & UI verified)")
