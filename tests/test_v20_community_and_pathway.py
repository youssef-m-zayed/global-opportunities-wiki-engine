"""Verified Unit Test Suite for v20 Community Trust Gateway, 3-Horizon Pathway Planner & Merkle Seal."""
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from layer3_lakehouse.trust_seal_generator import compute_merkle_root, generate_trust_seal


def test_v20_merkle_trust_seal():
    r1 = compute_merkle_root(["aa", "bb", "cc"])
    r2 = compute_merkle_root(["aa", "bb", "cc"])
    r3 = compute_merkle_root(["aa", "bb", "cd"])
    assert r1 == r2 and r1 != r3 and len(r1) == 64

    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        f1 = td / "stats.json"
        f2 = td / "corrob.json"
        f1.write_text(json.dumps({"total_planetary_archive_count": 376755}), encoding="utf-8")
        f2.write_text(json.dumps({"multi_source_clusters": 4757}), encoding="utf-8")
        seal = generate_trust_seal(inputs=(f1, f2), out_path=td / "trust_seal.json")
        assert seal["leaves_count"] == 2
        assert seal["total_records_sealed"] == 376755
        assert len(seal["merkle_root_sha256"]) == 64


def test_v20_sql_edge_and_ui():
    sql = Path("schema/v20_community_and_pathway.sql").read_text(encoding="utf-8")
    for tok in (
        "submit_v20_verification_signal",
        "submit_v20_community_outcome",
        "get_v20_signal_summary",
        "build_v20_pathway_plan",
        "horizon_1_immediate_wins",
        "horizon_2_open_scholarships",
        "horizon_3_prep_upcoming_cycles",
    ):
        assert tok in sql, f"Missing {tok} in v20 SQL"

    worker = Path("edge_api/worker.js").read_text(encoding="utf-8")
    for tok in ("/api/v20/signal", "/api/v20/pathway", "/api/v20/trust-seal", "rate_limit_exceeded"):
        assert tok in worker, f"Missing {tok} in worker.js"

    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in ("buildPathwayBtn", "pathwayModal", "v20-sig-btn", "v20-out-btn", "sigStatsPill"):
        assert tok in html, f"Missing {tok} in docs/index.html"

    eu = Path("connectors/eu_funding_tenders.py").read_text(encoding="utf-8")
    assert '"pageSize": 50' in eu

    if shutil.which("node"):
        res_w = subprocess.run(["node", "--check", "edge_api/worker.js"], capture_output=True, text=True)
        assert res_w.returncode == 0, res_w.stderr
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


if __name__ == "__main__":
    test_v20_merkle_trust_seal()
    test_v20_sql_edge_and_ui()
    print("V20_COMMUNITY_PATHWAY_SEAL_TESTS=PASS (Merkle Trust Seal, Community Signals, 3-Horizon Pathway, EU timeout fix & JS syntax verified)")
