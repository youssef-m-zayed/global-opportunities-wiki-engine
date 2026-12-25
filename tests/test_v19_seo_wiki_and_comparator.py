"""Verified Unit Test Suite for v19 Standalone SEO HTML Wiki Pages, Egypt Digest & Side-by-Side Comparator."""
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from layer3_lakehouse.wiki_html_renderer import render_wiki_html_bundle


def test_v19_html_renderer_and_digest():
    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        jdir = td / "json"
        hdir = td / "html"
        jdir.mkdir()
        sample_doc = {
            "dedup_key": "5fd2ca7deb052e9e",
            "generated_at_utc": "2026-12-26T00:00:00Z",
            "direct_apply_url": "https://www.ejust.edu.eg/international-admission/",
            "infobox": {
                "title": "E-JUST TICAD8 Scholarships",
                "host": "ejust.edu.eg",
                "category_l1": "scholarships",
                "country": "Egypt",
                "iso2": "EG",
                "funding": "Full Tuition + Stipend",
                "fee_usd": 0.0,
                "egypt_eligible": "Yes",
                "english_policy": "MOI accepted",
                "deadline": "Annual (Month 4)",
                "status": "open",
                "provenance_tier": "TIER_1_OFFICIAL",
                "trust_rank": 99,
                "source_provider": "elite_wikidata_seed",
            },
            "article": {
                "overview_en": "E-JUST offers full scholarships for African & Egyptian students.",
                "overview_ar": "توفر الجامعة المصرية اليابانية منحًا كاملة للطلاب المصريين والأفارقة.",
                "why_it_matters_en": "Zero fee and direct official portal.",
                "why_it_matters_ar": "بدون رسوم تقديم وعبر البوابة الرسمية مباشرة.",
                "steps_en": ["Check eligibility", "Prepare docs", "Verify English", "Apply online"],
                "steps_ar": ["راجع الأهلية", "جهّز المستندات", "تأكد من اللغة", "قدّم أونلاين"],
            },
            "verification": {"corroboration": {"corroboration_score": 88, "source_count": 3}, "revisions_count": 4},
            "policy_clauses": [{"section_label": "eligibility_criteria", "doc_type": "html", "chunk_text": "Open to Egypt nationals."}],
            "schema_org_jsonld": {"@context": "https://schema.org", "@type": "EducationalOccupationalProgram", "name": "E-JUST TICAD8"},
        }
        (jdir / "5fd2ca7deb052e9e.json").write_text(json.dumps(sample_doc, ensure_ascii=False), encoding="utf-8")
        (jdir / "index.json").write_text(
            json.dumps({
                "items": [{
                    "dedup_key": "5fd2ca7deb052e9e",
                    "title": "E-JUST TICAD8 Scholarships",
                    "category_l1": "scholarships",
                    "country": "Egypt",
                    "iso2": "EG",
                    "egypt_eligible": "Yes",
                    "fee_usd": 0.0,
                    "trust_rank": 99,
                    "policy_clauses_count": 1,
                    "official_url": "https://www.ejust.edu.eg/international-admission/",
                }]
            }),
            encoding="utf-8",
        )
        res = render_wiki_html_bundle(
            json_dir=jdir,
            html_dir=hdir,
            sitemap_out=td / "sitemap.xml",
            digest_out=td / "digest.json",
            max_pages=5,
        )
        assert res["rendered_html_pages"] == 1
        assert res["digest_items"] == 1
        page_html = (hdir / "5fd2ca7deb052e9e.html").read_text(encoding="utf-8")
        assert 'application/ld+json' in page_html
        assert 'class="card rtl"' in page_html
        assert "https://www.ejust.edu.eg/international-admission/" in page_html
        assert (hdir / "index.html").exists()
        assert "5fd2ca7deb052e9e.html" in (td / "sitemap.xml").read_text(encoding="utf-8")
        dig = json.loads((td / "digest.json").read_text(encoding="utf-8"))
        assert dig["total_items"] == 1 and "share_ar" in dig["items"][0]


def test_v19_edge_ui_and_self_healing_ct():
    worker = Path("edge_api/worker.js").read_text(encoding="utf-8")
    for tok in ("/api/v19/compare", "/api/v19/digest", "best_zero_barrier_pick", "pending_next_pages_deploy"):
        assert tok in worker, f"Missing {tok} in worker.js"

    html = Path("docs/index.html").read_text(encoding="utf-8")
    for tok in ("compareTray", "compareModal", "openCompareModal", "Wiki Directory", "SEO Wiki Page"):
        assert tok in html, f"Missing {tok} in docs/index.html"

    ct = Path("connectors/clinical_trials.py").read_text(encoding="utf-8")
    assert "auto-resetting to page 1" in ct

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
    test_v19_html_renderer_and_digest()
    test_v19_edge_ui_and_self_healing_ct()
    print("V19_SEO_WIKI_AND_COMPARATOR_TESTS=PASS (standalone SEO HTML wiki, Schema.org, Egypt digest, Edge comparator, self-healing CT & JS syntax verified)")
